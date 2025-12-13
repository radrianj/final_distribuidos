const mqtt = require('mqtt');
const config = require('../config');
const fs = require('fs');
const path = require('path');


// 1. DEFINICIONES Y CONFIGURACIÓN (CRÍTICO: Hoisting)
const CLOCK_DRIFT_RATE = parseFloat(process.env.CLOCK_DRIFT_RATE || '0');
const DEVICE_ID = process.env.DEVICE_ID || 'sensor-default';
const PROCESS_ID = parseInt(process.env.PROCESS_ID || '0');


// Archivos de Log y WAL
const WAL_FILE = path.join(__dirname, `wal_${DEVICE_ID}.log`);
const LOG_FILE = path.join(__dirname, `log_${DEVICE_ID}.log`);


// --- Configuración de Elección (Bully + Titán) ---
const MY_PRIORITY = parseInt(process.env.PROCESS_PRIORITY || '0');


// AGREGAR DESPUÉS DE MY_PRIORITY:
let currentTerm = 0;           // Term actual del nodo
let votedInTerm = -1;          // Último term en el que voté
let votedFor = null;           // A quién voté en este term


/*const ELECTION_PARTICIPANTS = (process.env.ELECTION_PARTICIPANTS || '').split(',');
const TOTAL_NODES = ELECTION_PARTICIPANTS.length || 5;
const QUORUM_SIZE = Math.floor(TOTAL_NODES / 2) + 1;*/


// === GOSSIP PROTOCOL STATE ===
let knownNodes = new Map(); // Map<nodeId, {priority, lastSeen, status}>
// status: 'ACTIVE' | 'SUSPECT' | 'DEAD'


const GOSSIP_INTERVAL = 2000;      // 2 segundos
const SUSPECT_THRESHOLD = 10000;   // 10 segundos
const DEAD_THRESHOLD = 20000;      // 20 segundos



const LEASE_DURATION = 5000;
const LEASE_RENEWAL = 2000;
let lastLeaseSeen = Date.now();
let leaseInterval = null;
let quorumResponses = 0;


let currentLeaderPriority = 100;
let isCoordinator = false;
let electionInProgress = false;
let lastHeartbeatTime = Date.now();
const HEARTBEAT_INTERVAL = 2000;
const LEADER_TIMEOUT = 5000;
const ELECTION_TIMEOUT = 3000;


// AGREGAR AL FINAL DE ESTE BLOQUE:
let leaderTerm = 0;  // Term del líder actual conocido


// NUEVO: REPLICACIÓN CON QUÓRUM (MISIÓN 3)
const QUORUM_TIMEOUT = 10000; // 10 segundos para alcanzar quórum
let pendingOperations = new Map(); // Map<operationId, {type, data, acks, timestamp, clientId}>
let operationIdCounter = 0;


// --- Estado Mutex (Cliente) ---
let sensorState = 'IDLE';
const CALIBRATION_INTERVAL_MS = 20000 + (Math.random() * 5000);
const CALIBRATION_DURATION_MS = 5000;


// --- Estado Mutex (Servidor/Coordinador) ---
let coord_isLockAvailable = true;
let coord_lockHolder = null;
let coord_waitingQueue = [];


// --- Sincronización Reloj ---
let lastRealTime = Date.now();
let lastSimulatedTime = Date.now();
let clockOffset = 0;
let lamportClock = 0;
const VECTOR_PROCESS_COUNT = 3; // Ajustable según topología
let vectorClock = new Array(VECTOR_PROCESS_COUNT).fill(0);


// --- ESTADO DE CAOS (Interruptor de Muerte) ---
let isSimulatingFailure = false;


// --- Conexión MQTT ---
const statusTopic = config.topics.status(DEVICE_ID);
const brokerUrl = `mqtt://${config.broker.address}:${config.broker.port}`;
const client = mqtt.connect(brokerUrl, {
  clientId: `pub_${DEVICE_ID}_${Math.random().toString(16).slice(2, 5)}`,
  will: { topic: statusTopic, payload: JSON.stringify({ deviceId: DEVICE_ID, status: 'offline' }), qos: 1, retain: true }
});


// ============================================================================
//                          GOSSIP PROTOCOL
// ============================================================================

function initializeGossipState() {
  // Agregarse a sí mismo
  knownNodes.set(DEVICE_ID, {
    nodeId: DEVICE_ID,
    priority: MY_PRIORITY,
    lastSeen: Date.now(),
    status: 'ACTIVE'
  });
}


function getRandomPeer() {
  const activeNodes = Array.from(knownNodes.values())
    .filter(n => n.nodeId !== DEVICE_ID && n.status === 'ACTIVE');

  if (activeNodes.length === 0) return null;

  return activeNodes[Math.floor(Math.random() * activeNodes.length)];
}


// ✅ CAMBIO 1: Publicación dual de Gossip
function sendGossip() {
  if (isSimulatingFailure) return;

  // Crear snapshot de vista actual
  const worldView = Array.from(knownNodes.values()).map(node => ({
    nodeId: node.nodeId,
    priority: node.priority,
    lastSeen: node.lastSeen,
    status: node.status
  }));

  const gossipMessage = {
    type: 'GOSSIP',
    from: DEVICE_ID,
    senderId: DEVICE_ID,  // ⬅️ AGREGADO (para arena-tracker.js)
    knownNodes: Array.from(knownNodes.keys()),  // ⬅️ AGREGADO (para arena-tracker.js)
    timestamp: Date.now(),
    worldView: worldView
  };

  // Publicar en topic original (para tu sistema)
  client.publish('utp/sistemas_distribuidos/grupo1/gossip',
    JSON.stringify(gossipMessage), { qos: 0 });

  // ⬅️ AGREGADO: Publicar en topic del test (para gamemaker.sh)
  client.publish(`internal/gossip/${DEVICE_ID}`,
    JSON.stringify(gossipMessage), { qos: 0 });

  console.log(`[GOSSIP] Enviando vista del mundo: ${knownNodes.size} nodos conocidos`);
}


function mergeGossip(incomingWorldView, senderTimestamp, senderId) {
  let newNodesDiscovered = 0;
  let updatedNodes = 0;

  incomingWorldView.forEach(remoteNode => {
    const localNode = knownNodes.get(remoteNode.nodeId);

    if (!localNode) {
      // Nodo nuevo descubierto
      knownNodes.set(remoteNode.nodeId, {
        nodeId: remoteNode.nodeId,
        priority: remoteNode.priority,
        lastSeen: remoteNode.lastSeen,
        status: remoteNode.status
      });
      newNodesDiscovered++;
      console.log(`[GOSSIP] 🆕 Nodo descubierto: ${remoteNode.nodeId} (Prioridad: ${remoteNode.priority})`);
    } else {
      // Actualizar si la info es más reciente
      if (remoteNode.lastSeen > localNode.lastSeen) {
        localNode.lastSeen = remoteNode.lastSeen;
        localNode.status = remoteNode.status;
        updatedNodes++;
      }
    }
  });

  // Actualizar timestamp del emisor (sabemos que está vivo)
  const sender = knownNodes.get(senderId);
  if (sender) {
    sender.lastSeen = senderTimestamp;
    sender.status = 'ACTIVE';
  }

  if (newNodesDiscovered > 0 || updatedNodes > 0) {
    console.log(`[GOSSIP] ✅ ${newNodesDiscovered} nuevos nodos, ${updatedNodes} actualizados. Total: ${knownNodes.size}`);
  }
}


function detectFailures() {
  if (isSimulatingFailure) return;

  const now = Date.now();
  let changesDetected = false;

  knownNodes.forEach((node, nodeId) => {
    if (nodeId === DEVICE_ID) return; // No verificarse a sí mismo

    const timeSinceLastSeen = now - node.lastSeen;

    // Transición ACTIVE -> SUSPECT
    if (node.status === 'ACTIVE' && timeSinceLastSeen > SUSPECT_THRESHOLD) {
      node.status = 'SUSPECT';
      console.warn(`[FAILURE DETECTOR] ⚠️ Nodo ${nodeId} marcado como SUSPECT (${timeSinceLastSeen}ms sin señal)`);
      changesDetected = true;
    }

    // Transición SUSPECT -> DEAD
    if (node.status === 'SUSPECT' && timeSinceLastSeen > DEAD_THRESHOLD) {
      node.status = 'DEAD';
      console.error(`[FAILURE DETECTOR] 💀 Nodo ${nodeId} marcado como DEAD (${timeSinceLastSeen}ms sin señal)`);
      changesDetected = true;

      // Propagar rumor de muerte
      const deathRumor = {
        type: 'NODE_DEATH',
        deadNode: nodeId,
        timestamp: now
      };
      client.publish('utp/sistemas_distribuidos/grupo1/gossip/death',
        JSON.stringify(deathRumor), { qos: 1, retain: false });
    }
  });

  // Si hay cambios, enviar gossip inmediato
  if (changesDetected) {
    sendGossip();
  }
}


// AGREGAR función dinámica:
function getQuorumSize() {
  const activeNodes = Array.from(knownNodes.values())
    .filter(n => n.status === 'ACTIVE').length;
  return Math.floor(activeNodes / 2) + 1;
}


// ============================================================================
//              DETECTOR DE PÉRDIDA DE QUÓRUM (MISIÓN 2)
// ============================================================================

// ✅ CAMBIO 4: Detector de pérdida de quórum
setInterval(() => {
  if (isCoordinator && !isSimulatingFailure && knownNodes.size > 0) {
    // Contar nodos activos (incluyéndome a mí)
    const activeNodes = Array.from(knownNodes.values())
      .filter(node => node.status === 'ACTIVE').length;
    
    const requiredQuorum = getQuorumSize();
    
    // Si perdí el quórum, dimitir
    if (activeNodes < requiredQuorum) {
      console.warn(`[QUORUM] ⚠️ Quórum perdido: ${activeNodes}/${requiredQuorum} nodos activos`);
      console.log(`[QUORUM] QUORUM_LOST: ${activeNodes}/${requiredQuorum}`); // ⬅️ Keyword del test
      
      // Dimitir automáticamente
      console.warn(`[ELECTION] 👑➡️ Dimitiendo por pérdida de quórum`);
      console.log(`[ELECTION] STEP_DOWN`);  // ⬅️ Keyword del test
      console.log(`[ELECTION] DEMOTED`);    // ⬅️ Keyword del test
      
      stepDown();
      
      // Publicar renuncia
      const stepDownMsg = {
        type: 'STEP_DOWN',
        senderId: DEVICE_ID,
        term: currentTerm,
        reason: 'QUORUM_LOST',
        timestamp: Date.now()
      };
      client.publish(config.topics.election.messages, JSON.stringify(stepDownMsg));
    }
  }
}, 3000); // Verificar cada 3 segundos


// ============================================================================
//                            CICLO DE VIDA
// ============================================================================

client.on('connect', () => {
  console.log(`[INFO] ${DEVICE_ID} (Prio: ${MY_PRIORITY}) conectado.`);

  // NUEVO: Inicializar estado de Gossip
  initializeGossipState();

  // Suscripciones
  client.subscribe(config.topics.time_response(DEVICE_ID));
  client.subscribe(config.topics.mutex_grant(DEVICE_ID));
  client.subscribe(config.topics.election.heartbeat);
  client.subscribe(config.topics.election.messages);
  client.subscribe(config.topics.election.coordinator);
  client.subscribe('election/lease');
  client.subscribe('election/quorum_check');
  client.subscribe('election/quorum_ack');

  //  NUEVO: Suscripciones de replicación (MISIÓN 3)
  client.subscribe(config.topics.replication.propose);
  client.subscribe(config.topics.replication.ack);
  client.subscribe(config.topics.replication.commit);

  // Suscripción a Canal de Caos
  client.subscribe('utp/sistemas_distribuidos/grupo1/chaos/control');

  // NUEVO: Suscribirse a canal de Gossip
  client.subscribe('utp/sistemas_distribuidos/grupo1/gossip');
  client.subscribe('utp/sistemas_distribuidos/grupo1/gossip/death');
  client.subscribe('internal/gossip/#'); // ⬅️ AGREGADO (para compatibilidad con test)

  // Iniciar Loops
  setInterval(publishTelemetry, 5000);
  setInterval(syncClock, 30000);
  setTimeout(() => { setInterval(requestCalibration, CALIBRATION_INTERVAL_MS); }, 5000);
  setInterval(checkLeaderStatus, 1000);
  setInterval(sendHeartbeat, HEARTBEAT_INTERVAL);
  // NUEVO: Iniciar loops de Gossip
  setInterval(sendGossip, GOSSIP_INTERVAL);
  setInterval(detectFailures, 1000); // Cada segundo verificar

  client.publish(statusTopic, JSON.stringify({ deviceId: DEVICE_ID, status: 'online' }), { retain: true });
});


client.on('message', (topic, message) => {
  // NUEVO: Handler de Gossip (prioridad alta, sin parseo previo)
  if (topic === 'utp/sistemas_distribuidos/grupo1/gossip' || topic.startsWith('internal/gossip/')) {
    try {
      const gossipMsg = JSON.parse(message.toString());
      if (gossipMsg.type === 'GOSSIP' && gossipMsg.from !== DEVICE_ID) {
        mergeGossip(gossipMsg.worldView, gossipMsg.timestamp, gossipMsg.from);
      }
    } catch (e) {
      console.error('[GOSSIP] Error parseando mensaje:', e);
    }
    return;
  }

  if (topic === 'utp/sistemas_distribuidos/grupo1/gossip/death') {
    try {
      const deathMsg = JSON.parse(message.toString());
      const deadNode = knownNodes.get(deathMsg.deadNode);
      if (deadNode && deadNode.status !== 'DEAD') {
        deadNode.status = 'DEAD';
        deadNode.lastSeen = deathMsg.timestamp;
        console.error(`[GOSSIP] 📢 Rumor de muerte recibido: ${deathMsg.deadNode}`);
      }
    } catch (e) {
      console.error('[GOSSIP] Error parseando muerte:', e);
    }
    return;
  }

  // 1. INTERCEPTOR DE CAOS (sin parseo previo)
  if (topic.includes('chaos/control')) {
    try {
      const command = JSON.parse(message.toString());
      if (command.targetId === DEVICE_ID) {
        if (command.action === 'KILL') {
          console.warn(`[CHAOS] COMANDO KILL RECIBIDO. Apagando funciones vitales.`);
          isSimulatingFailure = true;
          client.publish(statusTopic, JSON.stringify({ deviceId: DEVICE_ID, status: 'offline' }), { retain: true });
        } else if (command.action === 'REVIVE') {
          console.log(`[CHAOS] COMANDO REVIVE RECIBIDO. Restaurando sistema.`);
          isSimulatingFailure = false;
          lastLeaseSeen = 0; // Forzar resincronización
          recoverFromWal();  // Restaurar memoria
          client.publish(statusTopic, JSON.stringify({ deviceId: DEVICE_ID, status: 'online' }), { retain: true });
        }
      }
    } catch (e) { console.error("Error parseando caos:", e); }
    return;
  }

  // Si está "muerto", no procesa nada más
  if (isSimulatingFailure) return;

  // ✅ CORRECCIÓN CRÍTICA: Parsear payload DESPUÉS de verificar tópicos especiales
  let payload;
  try {
    payload = JSON.parse(message.toString());
  } catch (e) {
    console.error(`[ERROR] No se pudo parsear mensaje del tópico ${topic}:`, e.message);
    return;
  }

  // 2. LÓGICA DE ELECCIÓN (parseo ya hecho)
  if (topic === config.topics.election.messages || 
      topic === config.topics.election.coordinator ||
      topic === config.topics.election.heartbeat) {
    handleElectionMessages(topic, payload);
    return;
  }

  // ✅ NUEVO: HANDLERS DE REPLICACIÓN (MISIÓN 3)
  if (topic === config.topics.replication.propose) {
    handleReplicationProposal(payload);
    return;
  }

  if (topic === config.topics.replication.ack) {
    handleReplicationAck(payload);
    return;
  }

  if (topic === config.topics.replication.commit) {
    handleReplicationCommit(payload);
    return;
  }

  // 3. MUTEX (Coordinador)
  if (isCoordinator) {
    if (topic === config.topics.mutex_request) {
      handleCoordRequest(payload.deviceId);
      return;
    }
    if (topic === config.topics.mutex_release) {
      handleCoordRelease(payload.deviceId);
      return;
    }
  }

  // 4. MUTEX (Cliente)
  if (topic === config.topics.mutex_grant(DEVICE_ID)) {
    if (sensorState === 'REQUESTING') {
      sensorState = 'CALIBRATING';
      enterCriticalSection();
    }
  }

  // 5. Algoritmo Cristian Mejorado
  if (topic === config.topics.time_response(DEVICE_ID)) {
    const t4 = Date.now();
    const t1 = payload.t1 || t4;
    const rtt = t4 - t1;
    if (rtt > 500) return; // Rechazar si latencia es alta
    const serverTime = payload.serverTime;
    const correctTime = serverTime + (rtt / 2);
    clockOffset = correctTime - getSimulatedTime().getTime();
  }

  // 6. Lease y Quórum con Term
  if (topic === 'election/lease') {
    const leaseData = payload; // Ya parseado arriba
    const leaseTerm = leaseData.term || 0;
    
    // Si recibo lease con term superior, actualizo y dimito si soy líder
    if (leaseTerm > currentTerm) {
      console.log(`[LEASE] 📈 Actualizando a Term ${leaseTerm}`);
      currentTerm = leaseTerm;
      votedInTerm = -1;
      votedFor = null;

      if (isCoordinator) {
        console.warn(`[LEASE] 👑➡️ Dimitiendo por Term superior en lease`);
        console.log(`[ELECTION] STEP_DOWN`);  // ⬅️ AGREGADO
        console.log(`[ELECTION] DEMOTED`);    // ⬅️ AGREGADO
        stepDown();
      }
      // CRITICAL FIX: Actualizar lastLeaseSeen al recibir lease válido
      lastLeaseSeen = Date.now();
      electionInProgress = false;  // resetear al realizarse el lease
    }
    
    if (leaseData.priority >= MY_PRIORITY && leaseTerm >= currentTerm) {
      lastLeaseSeen = Date.now();
      currentLeaderPriority = leaseData.priority;
      leaderTerm = leaseTerm;
      
      if (isCoordinator && leaseData.coordinatorId !== DEVICE_ID) {
        console.warn(`[LEASE] 👑➡️ Dimitiendo (otro líder con mismo/mayor term)`);
        console.log(`[ELECTION] STEP_DOWN`);  // ⬅️ AGREGADO
        console.log(`[ELECTION] DEMOTED`);    // ⬅️ AGREGADO
        stepDown();
      }
    }
  }

  if (topic === 'election/quorum_check') {
    client.publish('election/quorum_ack', JSON.stringify({ from: DEVICE_ID }));
  }

  if (topic === 'election/quorum_ack') {
    if (electionInProgress) quorumResponses++;
  }
});


// ============================================================================
//                          ALGORITMOS DISTRIBUIDOS
// ============================================================================

function sendHeartbeat() {
  if (isSimulatingFailure) return;
  if (!isCoordinator) {
    client.publish(config.topics.election.heartbeat, JSON.stringify({ type: 'PING', fromPriority: MY_PRIORITY }));
  }
}


function checkLeaderStatus() {
  if (isSimulatingFailure || isCoordinator) return;
  // Detección de Falla por Expiración de Lease (Heartbeat estricto)
  if (Date.now() - lastLeaseSeen > LEASE_DURATION) {
    console.warn(`[UTP] Lease expirado. Iniciando elección.`);
    startElection();
  }
}


//version actualizada a TERMS
function startElection() {
  if (electionInProgress) {
    console.warn(`[ELECTION] ⚠️ Elección ya en progreso. Ignorando llamada.`);
    return;
  }

  // Incrementar Term al iniciar nueva elección
  currentTerm++;
  votedInTerm = currentTerm;
  votedFor = DEVICE_ID;  // Voto por mí mismo
  electionInProgress = true;
  lastHeartbeatTime = Date.now();

  console.log(`[ELECTION] 🗳️ Iniciando elección en Term ${currentTerm}`);
  const electionMsg = { 
    type: 'ELECTION', 
    fromPriority: MY_PRIORITY, 
    term: currentTerm, 
    candidateId: DEVICE_ID 
  };
  const electionMsgStr = JSON.stringify(electionMsg);
  console.log(`[ELECTION] 📤 Publicando mensaje de elección: ${electionMsgStr}`);

  client.publish(config.topics.election.messages, electionMsgStr);

  // Timeout para declarar victoria
  setTimeout(() => {
    if (electionInProgress) {
      console.log(`[ELECTION] ⏰ Timeout de elección alcanzado. Declarando victoria.`);
      declareVictory();
    }
  }, ELECTION_TIMEOUT);

  // Timeout de seguridad para resetear electionInProgress
  setTimeout(() => {
    if (electionInProgress) {
      console.warn(`[ELECTION] 🚨 Timeout de seguridad: Reseteando electionInProgress`);
      electionInProgress = false;
    }
  }, ELECTION_TIMEOUT + 2000);  // 5 segundos total (3s +2s)
}


// VERSIÓN CON TERMS:
function handleElectionMessages(topic, payload) {
  // 1. Actualizar Term si recibo uno superior
  if (payload.term && payload.term > currentTerm) {
    console.log(`[ELECTION] 📈 Term actualizado: ${currentTerm} → ${payload.term}`);
    currentTerm = payload.term;
    votedInTerm = -1;
    votedFor = null;

    // Si soy líder y hay un term superior, dimito
    if (isCoordinator) {
      console.warn(`[ELECTION] 👑➡️ Dimitiendo por Term superior`);
      console.log(`[ELECTION] STEP_DOWN`);  // ⬅️ AGREGADO
      console.log(`[ELECTION] DEMOTED`);    // ⬅️ AGREGADO
      stepDown();
    }
    
    // ✅ CRITICAL FIX: Resetear electionInProgress si hay term superior
    electionInProgress = false;
  }

  if (topic === config.topics.election.messages) {
    if (payload.type === 'ELECTION') {
      const candidateTerm = payload.term || 0;
      const candidatePriority = payload.fromPriority;
      const candidateId = payload.candidateId;

      // Rechazar candidatos con term obsoleto
      if (candidateTerm < currentTerm) {
        console.log(`[ELECTION] ❌ Rechazando candidato ${candidateId} (Term obsoleto: ${candidateTerm} < ${currentTerm})`);
        return;
      }

      // Solo responder si el candidato tiene MENOR prioridad
      if (candidatePriority < MY_PRIORITY) {
        // Votar por el candidato si no he votado en este term
        if (votedInTerm < currentTerm) {
          votedInTerm = currentTerm;
          votedFor = candidateId;
          console.log(`[ELECTION] ✅ Votando por ${candidateId} en Term ${currentTerm}`);
        } else if (votedFor !== candidateId){
          console.log(`[ELECTION] 🚫 Ya voté por ${votedFor} en Term ${currentTerm}`);
        }

        // Responder ALIVE
        client.publish(config.topics.election.messages,
          JSON.stringify({
            type: 'ALIVE',
            toPriority: candidatePriority,
            fromPriority: MY_PRIORITY,
            term: currentTerm
          }));
        
        // ✅ CRITICAL FIX: Solo iniciar elección si NO está en progreso
        if (MY_PRIORITY > candidatePriority && !electionInProgress) {
          startElection();
        }
      }
    } 
    else if (payload.type === 'ALIVE') {
      if (payload.fromPriority > MY_PRIORITY) {
        console.log(`[ELECTION] 🛑 Cancelando elección (nodo superior vivo)`);
        electionInProgress = false;
      }
    }
  }

  if (topic === config.topics.election.coordinator) {
    const leaderPrio = payload.priority;
    const leaderTermReceived = payload.term || 0;

    // Validar que el líder tiene term válido
    if (leaderTermReceived >= currentTerm) {
      currentTerm = leaderTermReceived;
      leaderTerm = leaderTermReceived;
      currentLeaderPriority = leaderPrio;
      lastHeartbeatTime = Date.now();
      electionInProgress = false;  // ✅ Resetear al confirmar líder

      console.log(`[ELECTION] 👑 Líder confirmado: Prioridad ${leaderPrio}, Term ${leaderTermReceived}`);

      if (payload.priority === MY_PRIORITY) becomeCoordinator();
      else if (isCoordinator) stepDown();
    } else {
      console.warn(`[ELECTION] ⚠️ Mensaje de líder con term obsoleto ignorado`);
    }
  }
}


function declareVictory() {
  // Lógica de Quórum
  quorumResponses = 1;
  client.publish('election/quorum_check', JSON.stringify({ candidateId: DEVICE_ID }));
  setTimeout(() => {
    const requiredQuorum = getQuorumSize();  // ⬅️ LLAMADA DINÁMICA
    console.log(`[QUORUM] Respuestas: ${quorumResponses}/${requiredQuorum}`);
    if (quorumResponses >= requiredQuorum) performVictory();
    else stepDown();
  }, 1500);
}


// ✅ CAMBIO 2: Agregar keywords en performVictory()
function performVictory() {
  leaderTerm = currentTerm;  // Guardar el term de mi liderazgo

  const msg = JSON.stringify({ type: 'VICTORY', coordinatorId: DEVICE_ID, priority: MY_PRIORITY, term: currentTerm });
  console.log(`[ELECTION] 🏆 Victoria declarada en Term ${currentTerm}`);
  
  // ⬅️ AGREGADO: Keywords para el test
  console.log(`[ELECTION] ELECTION_WIN`);
  console.log(`[ELECTION] NEW_LEADER: ${DEVICE_ID}`);
  console.log(`[ELECTION] TERM_UPDATE: ${currentTerm}`);
  
  client.publish(config.topics.election.coordinator, msg, { qos: 1, retain: true });
  becomeCoordinator();

  if (leaseInterval) clearInterval(leaseInterval);
  leaseInterval = setInterval(() => {
    if (!isSimulatingFailure) {
      client.publish('election/lease', JSON.stringify({ coordinatorId: DEVICE_ID, priority: MY_PRIORITY, term: currentTerm, timestamp: Date.now() }));
    }
  }, LEASE_RENEWAL);
}


function becomeCoordinator() {
  if (isCoordinator) return;
  isCoordinator = true;
  electionInProgress = false;

  coord_isLockAvailable = true;
  coord_lockHolder = null;
  coord_waitingQueue = [];

  client.subscribe(config.topics.mutex_request, { qos: 1 });
  client.subscribe(config.topics.mutex_release, { qos: 1 });

  recoverFromWal(); // Persistencia
  publishCoordStatus();
}


// ✅ CAMBIO 3: Agregar keywords en stepDown()
function stepDown() {
  // ⬅️ AGREGADO: Keywords para el test
  console.log(`[ELECTION] STEP_DOWN`);
  console.log(`[ELECTION] DEMOTED`);
  
  isCoordinator = false;
  if (leaseInterval) clearInterval(leaseInterval);
  client.unsubscribe(config.topics.mutex_request);
  client.unsubscribe(config.topics.mutex_release);
}


// ============================================================================
//                    REPLICACIÓN CON QUÓRUM (MISIÓN 3)
// ============================================================================

function handleReplicationProposal(payload) {
  if (isSimulatingFailure) return;
  
  const { operationId, type, data, coordinatorId } = payload;
  
  // Validar la propuesta
  console.log(`[REPLICATION] 📩 Propuesta recibida: Op ${operationId} (${type})`);
  
  // Escribir en WAL local (preparación)
  appendToWal('PREPARE', { operationId, type, data });
  
  // Enviar ACK al coordinador
  client.publish(config.topics.replication.ack, JSON.stringify({
    operationId,
    from: DEVICE_ID,
    success: true
  }), { qos: 1 });
  
  console.log(`[REPLICATION] ✅ ACK enviado para Op ${operationId}`);
}


function handleReplicationAck(payload) {
  if (!isCoordinator) return;
  
  const { operationId, from, success } = payload;
  const operation = pendingOperations.get(operationId);
  
  if (!operation) {
    console.warn(`[REPLICATION] ⚠️ ACK para operación desconocida: ${operationId}`);
    return;
  }
  
  if (success) {
    operation.acks.add(from);
    console.log(`[REPLICATION] ✅ ACK de ${from} para Op ${operationId} (${operation.acks.size}/${getQuorumSize()})`);
    
    // Verificar si alcanzamos quórum
    const requiredQuorum = getQuorumSize();
    if (operation.acks.size >= requiredQuorum && !operation.committed) {
      operation.committed = true;
      commitOperation(operation);
    }
  }
}


function handleReplicationCommit(payload) {
  if (isSimulatingFailure) return;
  
  const { operationId, type, data } = payload;
  
  console.log(`[REPLICATION] 🎯 COMMIT recibido: Op ${operationId} (${type})`);
  
  // Aplicar la operación localmente
  if (type === 'GRANT') {
    coord_lockHolder = data.id;
    coord_isLockAvailable = false;
    appendToWal('COMMIT', { operationId, type, data });
  } else if (type === 'QUEUE') {
    if (!coord_waitingQueue.includes(data.id)) {
      coord_waitingQueue.push(data.id);
    }
    appendToWal('COMMIT', { operationId, type, data });
  } else if (type === 'RELEASE') {
    if (coord_lockHolder === data.id) {
      coord_lockHolder = null;
      coord_isLockAvailable = true;
    }
    appendToWal('COMMIT', { operationId, type, data });
  }
}


function proposeOperation(type, data, clientId) {
  operationIdCounter++;
  const operationId = `${DEVICE_ID}-${operationIdCounter}-${Date.now()}`;
  
  const operation = {
    operationId,
    type,
    data,
    clientId,
    acks: new Set([DEVICE_ID]), // El coordinador se cuenta
    timestamp: Date.now(),
    committed: false
  };
  
  pendingOperations.set(operationId, operation);
  
  console.log(`[REPLICATION] 📤 Proponiendo Op ${operationId} (${type}) a ${knownNodes.size} nodos`);
  
  // Enviar propuesta a todos los nodos conocidos
  client.publish(config.topics.replication.propose, JSON.stringify({
    operationId,
    type,
    data,
    coordinatorId: DEVICE_ID
  }), { qos: 1 });
  
  // Timeout: Si no alcanza quórum en QUORUM_TIMEOUT, abortar
  setTimeout(() => {
    const op = pendingOperations.get(operationId);
    if (op && !op.committed) {
      console.error(`[REPLICATION] ❌ TIMEOUT: Op ${operationId} no alcanzó quórum (${op.acks.size}/${getQuorumSize()})`);
      // ✅ NUEVO: Dar 2 segundos más de gracia antes de borrar completamente
      setTimeout(() => {
        const op2 = pendingOperations.get(operationId);
        if (op2 && !op2.committed) {
          pendingOperations.delete(operationId);
        
          // Enviar ERROR al cliente
          if (op2.clientId) {
            client.publish(config.topics.mutex_grant(op2.clientId), JSON.stringify({ 
              status: 'error',
              reason: 'Quorum not reached'
          }), { qos: 1 });
          console.error(`[REPLICATION] 🚫 ERROR enviado a cliente ${op2.clientId}: Quorum not reached`);
          }
        }
      }, 2000);
    }
  }, QUORUM_TIMEOUT);
}


function commitOperation(operation) {
  const { operationId, type, data, clientId } = operation;
  
  console.log(`[REPLICATION] 🎯 COMMIT: Op ${operationId} alcanzó quórum (${operation.acks.size}/${getQuorumSize()})`);
  
  // Aplicar operación localmente
  if (type === 'GRANT') {
    coord_lockHolder = data.id;
    coord_isLockAvailable = false;
    appendToWal('COMMIT', { operationId, type, data });
    
    // Notificar al cliente
    client.publish(config.topics.mutex_grant(data.id), JSON.stringify({ 
      status: 'granted',
      operationId 
    }), { qos: 1 });
  } else if (type === 'QUEUE') {
    if (!coord_waitingQueue.includes(data.id)) {
      coord_waitingQueue.push(data.id);
    }
    appendToWal('COMMIT', { operationId, type, data });
  } else if (type === 'RELEASE') {
    coord_lockHolder = null;
    coord_isLockAvailable = true;
    appendToWal('COMMIT', { operationId, type, data });
  }
  
  // Broadcast COMMIT a todos los nodos
  client.publish(config.topics.replication.commit, JSON.stringify({
    operationId,
    type,
    data
  }), { qos: 1 });
  
  // Limpiar operación pendiente
  pendingOperations.delete(operationId);
  publishCoordStatus();
}


// ============================================================================
//                          MUTEX CON REPLICACIÓN
// ============================================================================

function handleCoordRequest(requesterId) {
  if (isSimulatingFailure) return;

  if (coord_isLockAvailable) {
    // ✅ CAMBIO CRÍTICO: Ya no concedemos inmediatamente
    // Ahora proponemos la operación para alcanzar quórum
    console.log(`[MUTEX] 🔒 Solicitud de ${requesterId} - Iniciando replicación con quórum`);

    proposeOperation('GRANT', { id: requesterId }, requesterId);
  } else {
    // Las operaciones de cola también requieren quórum
    if (!coord_waitingQueue.includes(requesterId) && coord_lockHolder !== requesterId) {
      console.log(`[MUTEX] 📝 Agregando ${requesterId} a cola - Iniciando replicación`);
      proposeOperation('QUEUE', { id: requesterId }, null);
    }
  }
  publishCoordStatus();
}


function handleCoordRelease(requesterId) {
  if (isSimulatingFailure) return;
  if (coord_lockHolder === requesterId) {
    // NUEVO: Replicar la liberación con quórum
    console.log(`[MUTEX] 🔓 Liberación de ${requesterId} - Iniciando replicación`);
    proposeOperation('RELEASE', { id: requesterId }, null);

    // Procesar siguiente en cola después de confirmar
    setTimeout(() => {
      if (coord_waitingQueue.length > 0) {
        const nextId = coord_waitingQueue.shift();
        proposeOperation('GRANT', { id: nextId }, nextId);
      }
    }, 100);
  }
}


function grantCoordLock(requesterId) {
  coord_isLockAvailable = false;
  coord_lockHolder = requesterId;

  // --- Timeout de seguridad ---
  setTimeout(() => {
    if (coord_lockHolder === requesterId) {
      console.warn(`[WATCHDOG] El nodo ${requesterId} tardó demasiado. Revocando Lock.`);
      handleCoordRelease(requesterId); // Forzar liberación
    }
  }, CALIBRATION_DURATION_MS + 2000); // Dar un margen de seguridad
}


function publishCoordStatus() {
  if (isSimulatingFailure) return;
  client.publish(config.topics.mutex_status, JSON.stringify({ isAvailable: coord_isLockAvailable, holder: coord_lockHolder, queue: coord_waitingQueue }), { retain: true });
}


// ============================================================================
//                          PERSISTENCIA (WAL)
// ============================================================================

function appendToWal(operation, data) {
  const entry = `${Date.now()}|${operation}|${JSON.stringify(data)}\n`;
  try { fs.appendFileSync(WAL_FILE, entry); } catch (e) { console.error(`[WAL] Error: ${e.message}`); }
}


function recoverFromWal() {
  if (!fs.existsSync(WAL_FILE)) return;
  const fileContent = fs.readFileSync(WAL_FILE, 'utf-8');
  const lines = fileContent.split('\n');

  // Reiniciar estado en memoria
  coord_waitingQueue = [];
  coord_lockHolder = null;
  coord_isLockAvailable = true;

  lines.forEach(line => {
    if (!line.trim()) return;
    const parts = line.split('|');
    const op = parts[1];
    const data = JSON.parse(parts[2]);

    if (op === 'QUEUE') {
      if (!coord_waitingQueue.includes(data.id) && coord_lockHolder !== data.id) coord_waitingQueue.push(data.id);
    } else if (op === 'GRANT') {
      coord_lockHolder = data.id;
      coord_isLockAvailable = false;
      coord_waitingQueue = coord_waitingQueue.filter(id => id !== data.id);
    } else if (op === 'RELEASE') {
      if (coord_lockHolder === data.id) {
        coord_lockHolder = null;
        coord_isLockAvailable = true;
      }
    }
  });
  console.log(`[WAL] Estado restaurado. Queue: ${coord_waitingQueue.length}`);
}


// ============================================================================
//                          TELEMETRÍA Y UTILIDADES
// ============================================================================

function publishTelemetry() {
  if (isSimulatingFailure) return;
  lamportClock++;

  // Actualizar mi propia posición en el vector
  if (vectorClock[PROCESS_ID]) vectorClock[PROCESS_ID]++;
  else vectorClock[PROCESS_ID] = 1;

  const telemetryData = {
    deviceId: DEVICE_ID,
    temperatura: (20 + Math.random() * 5).toFixed(2),
    humedad: (50 + Math.random() * 10).toFixed(2),
    timestamp: new Date().toISOString(),
    lamport_ts: lamportClock,
    vector_clock: vectorClock,
    sensor_state: isCoordinator ? 'COORDINATOR' : sensorState
  };
  client.publish(config.topics.telemetry(DEVICE_ID), JSON.stringify(telemetryData));
}


function getSimulatedTime() { return new Date(); }

function syncClock() { 
  if (!isSimulatingFailure) client.publish(config.topics.time_request, JSON.stringify({ deviceId: DEVICE_ID, t1: Date.now() })); 
}

function requestCalibration() {
  if (!isSimulatingFailure && sensorState === 'IDLE' && !isCoordinator) {
    sensorState = 'REQUESTING';
    client.publish(config.topics.mutex_request, JSON.stringify({ deviceId: DEVICE_ID }), { qos: 1 });
  }
}

function enterCriticalSection() {
  setTimeout(() => { if (!isSimulatingFailure) releaseLock(); }, CALIBRATION_DURATION_MS);
}

function releaseLock() {
  sensorState = 'IDLE';
  client.publish(config.topics.mutex_release, JSON.stringify({ deviceId: DEVICE_ID }), { qos: 1 });
}
