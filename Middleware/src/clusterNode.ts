import net from "net";
import fs from "fs";
import path from "path";
import { DB } from "./db";
import {
  Message,
  HeartbeatMessage,
  HeartbeatRequestMessage,
  ElectionMessage,
  ElectionOkMessage,
  NewLeaderMessage,
  ReplOpMessage,
  ReplAckMessage,
  ClientCreateVisitMessage,
  ClientCloseVisitMessage,
  ClientAdminMessage
} from "./messages";

interface PeerInfo {
  id: number;
  host: string;
  tcpPort: number;
}

interface Config {
  nodeId: number;
  host: string;
  tcpPort: number;
  peers: PeerInfo[];
  initialLeader?: number;
  stateDir?: string; // opcional para persistencia
}

type SocketWithBuffer = net.Socket & { buffer?: string };

export class ClusterNode {
  private config: Config;
  private db: DB;
  private server: net.Server;
  private peers: Map<number, SocketWithBuffer> = new Map();
  private isLeader = false;
  private leaderId: number | null = null;
  private nextOpId = 1;
  private lastHeartbeat = 0;

  // persistencia y term
  private stateDir: string;
  private stateFile: string;
  private currentTerm = 0;

  constructor(config: Config, db: DB) {
    this.config = config;
    this.db = db;
    this.server = net.createServer((socket) => this.handleConnection(socket as SocketWithBuffer));

    this.stateDir = config.stateDir || ".";
    this.stateFile = path.resolve(this.stateDir, `node_state_${this.config.nodeId}.json`);

    this.loadState();
    this.init();
  }

  // ===== Persistencia de estado local (term, nextOpId)
  private loadState() {
    try {
      if (fs.existsSync(this.stateFile)) {
        const s = JSON.parse(fs.readFileSync(this.stateFile, "utf8"));
        this.currentTerm = s.currentTerm || 0;
        this.nextOpId = s.nextOpId || this.nextOpId;
      }
    } catch (e: any) {
      console.warn("No se pudo cargar el estado del nodo:", e.message);
    }
  }

  private saveState() {
    try {
      const obj = { currentTerm: this.currentTerm, nextOpId: this.nextOpId };
      fs.writeFileSync(this.stateFile, JSON.stringify(obj), "utf8");
    } catch (e: any) {
      console.warn("No se pudo guardar el estado del nodo:", e.message);
    }
  }

  private init() {
    const { tcpPort, host, nodeId, peers, initialLeader } = this.config;

    this.server.listen(tcpPort, host, () => {
      console.log(`Nodo ${nodeId} escuchando en ${host}:${tcpPort}`);
    });

    // Conectar a peers
    peers.forEach((p) => {
      if (p.id !== nodeId) {
        this.connectToPeer(p);
      }
    });

    // Heartbeats (si soy líder)
    setInterval(() => this.sendHeartbeat(), 3000);

    // Checar si el líder murió (en followers)
    setInterval(() => this.checkLeaderTimeout(), 4000);

    // Bootstrapping: esperar un momento y preguntar si hay líder
    setTimeout(() => this.bootstrapIfNeeded(), 1500);
  }

  private connectToPeer(peer: PeerInfo) {
    const { nodeId } = this.config;
    const socket = net.createConnection(peer.tcpPort, peer.host, () => {
      console.log(`Nodo ${nodeId} conectado al peer ${peer.id}`);
      (socket as SocketWithBuffer).buffer = "";
      this.peers.set(peer.id, socket as SocketWithBuffer);
    });

    socket.on("error", () => {
      // silencioso
    });

    socket.on("close", () => {
      console.log(`Conexión con peer ${peer.id} cerrada`);
      this.peers.delete(peer.id);
      setTimeout(() => this.connectToPeer(peer), 3000);
    });

    socket.on("data", (data) => {
      const sock = socket as SocketWithBuffer;
      sock.buffer = (sock.buffer || "") + data.toString("utf8");
      let idx;
      while ((idx = sock.buffer.indexOf("\n")) >= 0) {
        const raw = sock.buffer.slice(0, idx);
        sock.buffer = sock.buffer.slice(idx + 1);
        if (raw.trim().length === 0) continue;
        try {
          const msg = JSON.parse(raw) as Message;
          this.handleMessage(msg, peer.id);
        } catch (e: any) {
          console.error("Mensaje inválido desde peer:", e.message);
        }
      }
    });
  }

  private handleConnection(socket: SocketWithBuffer) {
    socket.buffer = "";
    socket.on("data", (data) => {
      socket.buffer = (socket.buffer || "") + data.toString("utf8");
      let idx;
      while ((idx = socket.buffer.indexOf("\n")) >= 0) {
        const raw = socket.buffer.slice(0, idx);
        socket.buffer = socket.buffer.slice(idx + 1);
        if (raw.trim().length === 0) continue;
        try {
          const msg = JSON.parse(raw) as Message;
          this.handleMessage(msg, msg.fromId);
        } catch (e: any) {
          console.error("Mensaje inválido (lado servidor):", e.message);
        }
      }
    });
  }

  private sendToPeer(peerId: number, msg: Message) {
    const sock = this.peers.get(peerId);
    if (!sock) return;
    sock.write(JSON.stringify(msg) + "\n");
  }

  private broadcast(msg: Message) {
    for (const peerId of this.peers.keys()) {
      this.sendToPeer(peerId, msg);
    }
  }

  // ===== Heartbeat - HeartbeatRequest =====
  private sendHeartbeat() {
    if (!this.isLeader) return;
    const msg: HeartbeatMessage = {
      type: "HEARTBEAT",
      fromId: this.config.nodeId,
      term: this.currentTerm
    } as any;
    this.broadcast(msg);
  }

  private sendHeartbeatRequest() {
    const msg: HeartbeatRequestMessage = {
      type: "HEARTBEAT_REQUEST",
      fromId: this.config.nodeId,
      term: this.currentTerm
    } as any;
    this.broadcast(msg);
  }

  private checkLeaderTimeout() {
    if (this.isLeader) return; // yo soy el líder
    if (!this.leaderId) {
      // no hay líder conocido, iniciar elección
      this.startElection();
      return;
    }
    const elapsed = Date.now() - this.lastHeartbeat;
    if (elapsed > 10000) {
      console.log(`Nodo ${this.config.nodeId} detectó timeout del líder (${elapsed}ms). Iniciando elección...`);
      this.leaderId = null;
      this.startElection();
    }
  }

  private bootstrapIfNeeded() {
    // Si no hay líder conocido, preguntar primero por heartbeats; el que no reciba nada puede autoelegirse
    this.sendHeartbeatRequest();
    setTimeout(() => {
      if (!this.leaderId) {
        // Si aún no hay líder, primero en arrancar toma liderazgo
        console.log(`Nodo ${this.config.nodeId} no detectó líder, se declarará líder de bootstrap (term ${this.currentTerm + 1})`);
        this.currentTerm++;
        this.saveState();
        this.becomeLeader();
      }
    }, 1500);
  }

  // ===== Elecciones con term (Bully + term persistente) =====
  private startElection() {
    console.log(`Nodo ${this.config.nodeId} iniciando elección...`);
    this.currentTerm++;
    this.saveState();

    const higherPeers = this.config.peers.filter((p) => p.id > this.config.nodeId);
    if (higherPeers.length === 0) {
      this.becomeLeader();
      return;
    }

    const msg: ElectionMessage = {
      type: "ELECTION",
      fromId: this.config.nodeId,
      term: this.currentTerm
    } as any;

    higherPeers.forEach((p) => this.sendToPeer(p.id, msg));

    // Espera ELECTION_OK por un tiempo limitado (simplificado)
    setTimeout(() => {
      // Si no vino OK y aún no hay líder -> me hago líder
      if (!this.leaderId && !this.isLeader) {
        this.becomeLeader();
      }
    }, 2000);
  }

  private becomeLeader() {
    this.isLeader = true;
    this.leaderId = this.config.nodeId;
    this.lastHeartbeat = Date.now();
    this.saveState();
    console.log(`Nodo ${this.config.nodeId} se convirtió en LÍDER (term ${this.currentTerm})`);
    const msg: NewLeaderMessage = {
      type: "NEW_LEADER",
      fromId: this.config.nodeId,
      leaderId: this.config.nodeId,
      term: this.currentTerm
    } as any;
    this.broadcast(msg);
  }

  private handleMessage(msg: Message, fromPeerId: number) {
    // Si el mensaje tiene term y es menor, ignorarlo
    if ((msg as any).term !== undefined) {
      const msgTerm = (msg as any).term as number;
      if (msgTerm < this.currentTerm) {
        return;
      }
      if (msgTerm > this.currentTerm) {
        this.currentTerm = msgTerm;
        this.saveState();
      }
    }

    switch (msg.type) {
      case "HEARTBEAT":
        if (this.leaderId !== msg.fromId) {
          this.leaderId = msg.fromId;
          console.log(`Nodo ${this.config.nodeId} reconoce líder: Nodo ${msg.fromId}`);
        }
        this.lastHeartbeat = Date.now();
        break;

      case "HEARTBEAT_REQUEST": {
        // responder con un HEARTBEAT si soy líder
        if (this.isLeader) {
          const hb: HeartbeatMessage = { type: "HEARTBEAT", fromId: this.config.nodeId, term: this.currentTerm } as any;
          this.sendToPeer(msg.fromId, hb);
        }
        break;
      }

      case "ELECTION": {
        const em = msg as ElectionMessage;
        if (this.config.nodeId > em.fromId) {
          const reply: ElectionOkMessage = { type: "ELECTION_OK", fromId: this.config.nodeId, term: this.currentTerm } as any;
          this.sendToPeer(em.fromId, reply);
          // iniciar elección propia si el término del mensaje nos permite
          if (em.term >= this.currentTerm) {
            this.startElection();
          }
        }
        break;
      }

      case "ELECTION_OK":
        // si recibimos OK significa que hay un participante mayor -> esperar NEW_LEADER
        break;

      case "NEW_LEADER": {
        const nl = msg as NewLeaderMessage;
        if (nl.term >= this.currentTerm) {
          this.isLeader = nl.leaderId === this.config.nodeId;
          this.leaderId = nl.leaderId;
          this.lastHeartbeat = Date.now();
          this.currentTerm = nl.term;
          this.saveState();
          console.log(`Nodo ${this.config.nodeId} reconoce nuevo líder: Nodo ${nl.leaderId} (term ${nl.term})`);
        }
        break;
      }

      case "REPL_OP":
        this.applyReplicationOp(msg as ReplOpMessage);
        break;

      case "REPL_ACK":
        // podría contar ACKs si se desea quórum
        break;

      case "CLIENT_CREATE_VISIT":
        this.handleClientCreateVisit(msg as ClientCreateVisitMessage);
        break;

      case "CLIENT_CLOSE_VISIT":
        this.handleClientCloseVisit(msg as ClientCloseVisitMessage);
        break;

      case "CLIENT_ADMIN": {
        const am = msg as ClientAdminMessage;
        // si soy líder, ejecutar admin; si no, ignorar (o reenviar)
        if (this.isLeader) {
          const { action, data } = am.payload;
          const op: ReplOpMessage = {
            type: "REPL_OP",
            fromId: this.config.nodeId,
            opId: this.nextOpId++,
            op: { kind: action, data }
          } as any;
          this.saveState();
          // aplicar localmente
          this.applyReplicationOp(op);
          // propagar
          this.broadcast(op);
        }
        break;
      }
    }
  }

  // ===== API para CLI =====
  public clientCreateVisit(pacienteId: number, trabajadorId: number, sala: string) {
    if (this.isLeader) {
      this.createVisitAsLeader(pacienteId, trabajadorId, sala);
    } else if (this.leaderId) {
      const msg: ClientCreateVisitMessage = {
        type: "CLIENT_CREATE_VISIT",
        fromId: this.config.nodeId,
        payload: { pacienteId, trabajadorSocialId: trabajadorId, sala }
      } as any;
      this.sendToPeer(this.leaderId, msg);
      console.log(`Nodo ${this.config.nodeId} reenvi&oacute; creación de visita al líder ${this.leaderId}`);
    } else {
      console.log("No hay líder conocido, no se puede crear la visita");
    }
  }

  public clientCloseVisit(visitId: number) {
    if (this.isLeader) {
      this.closeVisitAsLeader(visitId);
    } else if (this.leaderId) {
      const msg: ClientCloseVisitMessage = {
        type: "CLIENT_CLOSE_VISIT",
        fromId: this.config.nodeId,
        payload: { visitId }
      } as any;
      this.sendToPeer(this.leaderId, msg);
      console.log(`Nodo ${this.config.nodeId} reenvi&oacute; cierre de visita al líder ${this.leaderId}`);
    } else {
      console.log("No hay líder conocido, no se puede cerrar la visita");
    }
  }

  // ===== Admin desde CLI (públicos) =====
  public adminAddDoctor(nombre: string, especialidad: string) {
    if (this.isLeader) {
      const info = this.db.run("INSERT INTO DOCTORES (nombre, especialidad, disponible) VALUES (?, ?, 1)", [nombre, especialidad]);
      const newId = Number(info.lastInsertRowid);
      const op: ReplOpMessage = {
        type: "REPL_OP",
        fromId: this.config.nodeId,
        opId: this.nextOpId++,
        op: { kind: "add_doctor", data: { id: newId, nombre, especialidad } }
      } as any;
      this.saveState();
      this.broadcast(op);
      console.log(`Líder ${this.config.nodeId} agregó doctor ${newId} (${nombre})`);
    } else if (this.leaderId) {
      const msg: ClientAdminMessage = {
        type: "CLIENT_ADMIN",
        fromId: this.config.nodeId,
        payload: { action: "add_doctor", data: { nombre, especialidad } }
      } as any;
      this.sendToPeer(this.leaderId, msg);
      console.log(`Petición de agregar doctor reenviada al líder ${this.leaderId}`);
    } else {
      console.log("No hay líder conocido, no se puede agregar doctor");
    }
  }

  public adminRemoveDoctor(id: number) {
    if (this.isLeader) {
      this.db.run("DELETE FROM DOCTORES WHERE id = ?", [id]);
      const op: ReplOpMessage = {
        type: "REPL_OP",
        fromId: this.config.nodeId,
        opId: this.nextOpId++,
        op: { kind: "remove_doctor", data: { id } }
      } as any;
      this.saveState();
      this.broadcast(op);
      console.log(`Líder ${this.config.nodeId} eliminó doctor ${id}`);
    } else if (this.leaderId) {
      const msg: ClientAdminMessage = {
        type: "CLIENT_ADMIN",
        fromId: this.config.nodeId,
        payload: { action: "remove_doctor", data: { id } }
      } as any;
      this.sendToPeer(this.leaderId, msg);
      console.log(`Petición de eliminar doctor reenviada al líder ${this.leaderId}`);
    } else {
      console.log("No hay líder conocido, no se puede eliminar doctor");
    }
  }

  public adminAddWorker(nombre: string) {
    if (this.isLeader) {
      const info = this.db.run("INSERT INTO TRABAJADORES_SOCIALES (nombre) VALUES (?)", [nombre]);
      const newId = Number(info.lastInsertRowid);
      const op: ReplOpMessage = {
        type: "REPL_OP",
        fromId: this.config.nodeId,
        opId: this.nextOpId++,
        op: { kind: "add_worker", data: { id: newId, nombre } }
      } as any;
      this.saveState();
      this.broadcast(op);
      console.log(`Líder ${this.config.nodeId} agregó trabajador social ${newId}`);
    } else if (this.leaderId) {
      const msg: ClientAdminMessage = {
        type: "CLIENT_ADMIN",
        fromId: this.config.nodeId,
        payload: { action: "add_worker", data: { nombre } }
      } as any;
      this.sendToPeer(this.leaderId, msg);
      console.log(`Petición de agregar trabajador reenviada al líder ${this.leaderId}`);
    } else {
      console.log("No hay líder conocido, no se puede agregar trabajador");
    }
  }

  public adminRemoveWorker(id: number) {
    if (this.isLeader) {
      this.db.run("DELETE FROM TRABAJADORES_SOCIALES WHERE id = ?", [id]);
      const op: ReplOpMessage = {
        type: "REPL_OP",
        fromId: this.config.nodeId,
        opId: this.nextOpId++,
        op: { kind: "remove_worker", data: { id } }
      } as any;
      this.saveState();
      this.broadcast(op);
      console.log(`Líder ${this.config.nodeId} eliminó trabajador ${id}`);
    } else if (this.leaderId) {
      const msg: ClientAdminMessage = {
        type: "CLIENT_ADMIN",
        fromId: this.config.nodeId,
        payload: { action: "remove_worker", data: { id } }
      } as any;
      this.sendToPeer(this.leaderId, msg);
      console.log(`Petición de eliminar trabajador reenviada al líder ${this.leaderId}`);
    } else {
      console.log("No hay líder conocido, no se puede eliminar trabajador");
    }
  }

  public adminAddPatient(nombre: string, edad: number | null, sexo: string) {
    if (this.isLeader) {
      const info = this.db.run("INSERT INTO PACIENTES (nombre, edad, sexo) VALUES (?, ?, ?)", [nombre, edad, sexo]);
      const newId = Number(info.lastInsertRowid);
      const op: ReplOpMessage = {
        type: "REPL_OP",
        fromId: this.config.nodeId,
        opId: this.nextOpId++,
        op: { kind: "add_patient", data: { id: newId, nombre, edad, sexo } }
      } as any;
      this.saveState();
      this.broadcast(op);
      console.log(`Líder ${this.config.nodeId} agregó paciente ${newId}`);
    } else if (this.leaderId) {
      const msg: ClientAdminMessage = {
        type: "CLIENT_ADMIN",
        fromId: this.config.nodeId,
        payload: { action: "add_patient", data: { nombre, edad, sexo } }
      } as any;
      this.sendToPeer(this.leaderId, msg);
      console.log(`Petición de agregar paciente reenviada al líder ${this.leaderId}`);
    } else {
      console.log("No hay líder conocido, no se puede agregar paciente");
    }
  }

  public adminRemovePatient(id: number) {
    if (this.isLeader) {
      this.db.run("DELETE FROM PACIENTES WHERE id = ?", [id]);
      const op: ReplOpMessage = {
        type: "REPL_OP",
        fromId: this.config.nodeId,
        opId: this.nextOpId++,
        op: { kind: "remove_patient", data: { id } }
      } as any;
      this.saveState();
      this.broadcast(op);
      console.log(`Líder ${this.config.nodeId} eliminó paciente ${id}`);
    } else if (this.leaderId) {
      const msg: ClientAdminMessage = {
        type: "CLIENT_ADMIN",
        fromId: this.config.nodeId,
        payload: { action: "remove_patient", data: { id } }
      } as any;
      this.sendToPeer(this.leaderId, msg);
      console.log(`Petición de eliminar paciente reenviada al líder ${this.leaderId}`);
    } else {
      console.log("No hay líder conocido, no se puede eliminar paciente");
    }
  }

  // ===== Handlers en el líder (clientes y admin)
  private handleClientCreateVisit(msg: ClientCreateVisitMessage) {
    if (!this.isLeader) return;
    const { pacienteId, trabajadorSocialId, sala } = msg.payload as any;
    this.createVisitAsLeader(pacienteId, trabajadorSocialId, sala);
  }

  private handleClientCloseVisit(msg: ClientCloseVisitMessage) {
    if (!this.isLeader) return;
    this.closeVisitAsLeader(msg.payload.visitId);
  }

  // ===== Lógica de negocio =====
  private createVisitAsLeader(pacienteId: number, trabajadorId: number, sala: string) {
    // Validaciones: paciente no debe tener visita abierta
    const existing = this.db.get("SELECT * FROM VISITAS WHERE paciente_id = ? AND estado != 'CERRADA' LIMIT 1", [pacienteId]);
    if (existing) {
      console.log(`Paciente ${pacienteId} ya está asignado en la visita ${existing.id}`);
      return;
    }

    const doctor = this.db.get("SELECT id FROM DOCTORES WHERE disponible = 1 LIMIT 1");
    const cama = this.db.get("SELECT id FROM CAMAS WHERE disponible = 1 LIMIT 1");
    if (!doctor || !cama) {
      console.log("No hay recursos disponibles (doctor/cama)");
      return;
    }

    const insertResult = this.db.run(
      "INSERT INTO VISITAS (paciente_id, sala, trabajador_social_id, estado, consecutivo) VALUES (?, ?, ?, 'ABIERTA', 0)",
      [pacienteId, sala, trabajadorId]
    );
    const visitId = Number(insertResult.lastInsertRowid);

    const cntRow = this.db.get("SELECT COUNT(*) as c FROM VISITAS WHERE sala = ?", [sala]);
    const consecutivo = (cntRow && cntRow.c) || 1;
    const folio = `${pacienteId}-${doctor.id}-${sala}-${consecutivo}`;

    this.db.transaction(() => {
      this.db.run(
        "UPDATE VISITAS SET doctor_id = ?, cama_id = ?, folio = ?, estado = 'ASIGNADA', consecutivo = ? WHERE id = ?",
        [doctor.id, cama.id, folio, consecutivo, visitId]
      );
      this.db.run("UPDATE DOCTORES SET disponible = 0 WHERE id = ?", [doctor.id]);
      this.db.run("UPDATE CAMAS SET disponible = 0 WHERE id = ?", [cama.id]);
      this.db.run(
        "INSERT INTO WAL_LOG (op_type, payload) VALUES (?, ?)",
        ["assign_visit", JSON.stringify({ visitId, pacienteId, trabajadorId, sala, doctorId: doctor.id, camaId: cama.id, folio, consecutivo })]
      );
    });

    console.log(`\n  Líder ${this.config.nodeId} creó visita ${visitId}, doctor=${doctor.id}, cama=${cama.id}, folio=${folio}\n`);

    const op: ReplOpMessage = {
      type: "REPL_OP",
      fromId: this.config.nodeId,
      opId: this.nextOpId++,
      op: {
        kind: "assign_visit",
        data: {
          visitId,
          doctorId: doctor.id,
          camaId: cama.id,
          folio,
          estado: "ASIGNADA",
          consecutivo,
          pacienteId,
          trabajadorId,
          sala
        }
      }
    } as any;

    // escribir archivo WAL saliente para intercambio por archivos (opcional)
    this.writeOutgoingWal(op);

    this.saveState();
    this.broadcast(op);
  }

  private closeVisitAsLeader(visitId: number) {
    const v = this.db.get("SELECT * FROM VISITAS WHERE id = ?", [visitId]);
    if (!v) {
      console.log(`Visita ${visitId} no existe`);
      return;
    }
    if (v.estado === "CERRADA") {
      console.log(`Visita ${visitId} ya estaba cerrada`);
      return;
    }

    this.db.transaction(() => {
      this.db.run("UPDATE VISITAS SET estado='CERRADA', cerrado_en=CURRENT_TIMESTAMP WHERE id = ?", [visitId]);
      if (v.doctor_id) this.db.run("UPDATE DOCTORES SET disponible = 1 WHERE id = ?", [v.doctor_id]);
      if (v.cama_id) this.db.run("UPDATE CAMAS SET disponible = 1 WHERE id = ?", [v.cama_id]);
      this.db.run(
        "INSERT INTO WAL_LOG (op_type, payload) VALUES (?, ?)",
        ["close_visit", JSON.stringify({ visitId, doctorId: v.doctor_id, camaId: v.cama_id })]
      );
    });

    console.log(`Líder ${this.config.nodeId} cerró visita ${visitId}`);

    const op: ReplOpMessage = {
      type: "REPL_OP",
      fromId: this.config.nodeId,
      opId: this.nextOpId++,
      op: { kind: "close_visit", data: { visitId, doctorId: v.doctor_id, camaId: v.cama_id } }
    } as any;

    this.writeOutgoingWal(op);
    this.saveState();
    this.broadcast(op);
  }

  private writeOutgoingWal(op: ReplOpMessage) {
    try {
      const outDir = path.resolve("./outgoing_wal");
      if (!fs.existsSync(outDir)) fs.mkdirSync(outDir, { recursive: true });
      const filename = path.join(outDir, `node${this.config.nodeId}_op${op.opId}.json`);
      fs.writeFileSync(filename, JSON.stringify(op), "utf8");
    } catch (e: any) {
      console.warn("No se pudo escribir outgoing_wal:", e.message);
    }
  }

  private applyReplicationOp(msg: ReplOpMessage) {
    const { kind, data } = msg.op;

    if (kind === "assign_visit") {
      const d = data;
      this.db.transaction(() => {
        const v = this.db.get("SELECT * FROM VISITAS WHERE id = ?", [d.visitId]);
        if (!v) {
          this.db.run(
            "INSERT INTO VISITAS (id, paciente_id, sala, trabajador_social_id, estado, doctor_id, cama_id, folio, consecutivo) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
              d.visitId,
              d.pacienteId,
              d.sala,
              d.trabajadorId,
              d.estado,
              d.doctorId,
              d.camaId,
              d.folio,
              d.consecutivo
            ]
          );
        } else {
          this.db.run(
            "UPDATE VISITAS SET doctor_id = ?, cama_id = ?, folio = ?, estado = ?, consecutivo = ? WHERE id = ?",
            [d.doctorId, d.camaId, d.folio, d.estado, d.consecutivo, d.visitId]
          );
        }

        // marcan como ocupados (siempre)
        this.db.run("UPDATE DOCTORES SET disponible = 0 WHERE id = ?", [d.doctorId]);
        this.db.run("UPDATE CAMAS SET disponible = 0 WHERE id = ?", [d.camaId]);
      });
    } else if (kind === "close_visit") {
      const d = data;
      this.db.transaction(() => {
        this.db.run("UPDATE VISITAS SET estado='CERRADA', cerrado_en=CURRENT_TIMESTAMP WHERE id = ?", [d.visitId]);
        if (d.doctorId) this.db.run("UPDATE DOCTORES SET disponible = 1 WHERE id = ?", [d.doctorId]);
        if (d.camaId) this.db.run("UPDATE CAMAS SET disponible = 1 WHERE id = ?", [d.camaId]);
      });
    } else if (kind === "add_doctor") {
      const d = data;
      // usar INSERT OR IGNORE para evitar duplicados si ya existe
      this.db.run("INSERT OR IGNORE INTO DOCTORES (id, nombre, especialidad, disponible) VALUES (?, ?, ?, 1)", [d.id, d.nombre, d.especialidad]);
    } else if (kind === "remove_doctor") {
      const d = data;
      this.db.run("DELETE FROM DOCTORES WHERE id = ?", [d.id]);
    } else if (kind === "add_patient") {
      const d = data;
      this.db.run("INSERT OR IGNORE INTO PACIENTES (id, nombre, edad, sexo) VALUES (?, ?, ?, ?)", [d.id, d.nombre, d.edad, d.sexo]);
    } else if (kind === "remove_patient") {
      const d = data;
      this.db.run("DELETE FROM PACIENTES WHERE id = ?", [d.id]);
    } else if (kind === "add_worker") {
      const d = data;
      this.db.run("INSERT OR IGNORE INTO TRABAJADORES_SOCIALES (id, nombre) VALUES (?, ?)", [d.id, d.nombre]);
    } else if (kind === "remove_worker") {
      const d = data;
      this.db.run("DELETE FROM TRABAJADORES_SOCIALES WHERE id = ?", [d.id]);
    }

    const ack: ReplAckMessage = {
      type: "REPL_ACK",
      fromId: this.config.nodeId,
      opId: msg.opId,
      ok: true
    } as any;
    this.sendToPeer(msg.fromId, ack);
  }

  public listVisits() {
    const rows = this.db.all("SELECT * FROM VISITAS ORDER BY creado_en DESC");
    console.table(rows);
  }

  public showWalLog() {
    const rows = this.db.all("SELECT * FROM WAL_LOG ORDER BY id DESC");
    console.table(rows);
  }

  // importar archivos WAL desde carpeta
  public importWalFromFolder(folder: string) {
    try {
      if (!fs.existsSync(folder)) {
        console.log("Carpeta no existe:", folder);
        return;
      }
      const files = fs.readdirSync(folder).filter((f) => f.endsWith(".json"));
      files.forEach((f) => {
        try {
          const content = fs.readFileSync(path.join(folder, f), "utf8");
          const op = JSON.parse(content) as ReplOpMessage;
          // aplicar si no lo tenemos
          this.applyReplicationOp(op);
        } catch (e: any) {
          console.warn("Error procesando archivo WAL", f, e.message);
        }
      });
      console.log("Importación de WAL completa desde:", folder);
    } catch (e: any) {
      console.warn("Error importando WAL:", e.message);
    }
  }

  public getLeaderId() {
    return this.leaderId;
  }
}