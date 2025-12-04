// node.ts
import fs from "fs";
import path from "path";
import readline from "readline";
import { DB } from "./db";
import { ClusterNode } from "./clusterNode";

const CONFIG_PATH = process.argv[2] || "./config.json";

if (!fs.existsSync(CONFIG_PATH)) {
  console.error("Falta archivo de configuración. Ejecuta: node dist/node.js ./config-nodeX.json");
  process.exit(1);
}

const config = JSON.parse(fs.readFileSync(CONFIG_PATH, "utf8"));
const dbFile = config.dbFile || "./db.sqlite";
const schemaFile = config.schemaFile || path.resolve(__dirname, "..", "schema.sql");

const db = new DB(dbFile, schemaFile);
const node = new ClusterNode(
  {
    nodeId: config.nodeId,
    host: config.host,
    tcpPort: config.tcpPort,
    peers: config.peers,
    initialLeader: config.initialLeader,
    stateDir: config.stateDir || "."
  },
  db
);

console.log(`Nodo ${config.nodeId} iniciado. Menú en español disponible.`);

const rl = readline.createInterface({
  input: process.stdin,
  output: process.stdout,
  terminal: true
});

/* ============================================================
   EXPORTAR LOGS A ARCHIVO
   ============================================================ */
function exportarLogs(db: DB, nodeId: number) {
  try {
    const rows = db.all("SELECT * FROM WAL_LOG ORDER BY id ASC");

    const fileName = `logs-node${nodeId}.log`;
    let contenido = `==== LOGS DEL NODO ${nodeId} ====\n\n`;

    for (const row of rows) {
      contenido += `ID: ${row.id}\n`;
      contenido += `TIPO: ${row.op_type}\n`;
      contenido += `FECHA: ${row.created_at}\n`;
      contenido += `PAYLOAD:\n${row.payload}\n`;
      contenido += "-----------------------------\n";
    }

    fs.writeFileSync(fileName, contenido, "utf8");
    console.log(`\n✔ Logs exportados a: ${fileName}\n`);
  } catch (err) {
    console.error("❌ Error al exportar logs:", err);
  }
}

/* ============================================================
   MENÚ
   ============================================================ */
function showMenu() {
  console.log("\n===== SISTEMA DISTRIBUIDO DE EMERGENCIAS (Nodo " + config.nodeId + ") =====");
  console.log("1  - Crear visita");
  console.log("2  - Cerrar visita");
  console.log("3  - Añadir doctor");
  console.log("4  - Quitar doctor");
  console.log("5  - Añadir trabajador social");
  console.log("6  - Quitar trabajador social");
  console.log("7  - Añadir paciente");
  console.log("8  - Quitar paciente");
  console.log("9  - Ver doctores");
  console.log("10 - Ver camas");
  console.log("11 - Ver pacientes");
  console.log("12 - Ver visitas abiertas");
  console.log("13 - Ver historial WAL (logs)");
  console.log("14 - Importar WAL desde carpeta (ej: ./outgoing_wal)");
  console.log("15 - Forzar elección de nuevo líder");
  console.log("16 - Ver líder actual");
  console.log("17 - Exportar logs a archivo .log");
  console.log("0  - Salir");
}

async function prompt(question: string) {
  return new Promise<string>((resolve) => rl.question(question, resolve));
}

/* ============================================================
   LOOP PRINCIPAL
   ============================================================ */
async function loop() {
  showMenu();
  while (true) {
    const opt = (await prompt("Seleccione una opción: ")).trim();
    if (opt === "0") {
      process.exit(0);
    }

    switch (opt) {
      case "1": {
        const pacienteId = Number(await prompt("ID paciente: "));
        const trabajadorId = Number(await prompt("ID trabajador social: "));
        const sala = (await prompt("Sala: ")).trim();
        node.clientCreateVisit(pacienteId, trabajadorId, sala);
        break;
      }

      case "2": {
        const visitId = Number(await prompt("ID visita: "));
        node.clientCloseVisit(visitId);
        break;
      }

      case "3": {
        const nombre = (await prompt("Nombre del doctor: ")).trim();
        const esp = (await prompt("Especialidad (opcional): ")).trim();
        node.adminAddDoctor(nombre, esp);
        break;
      }

      case "4": {
        const id = Number(await prompt("ID doctor a quitar: "));
        node.adminRemoveDoctor(id);
        break;
      }

      case "5": {
        const nombre = (await prompt("Nombre trabajador social: ")).trim();
        node.adminAddWorker(nombre);
        break;
      }

      case "6": {
        const id = Number(await prompt("ID trabajador a quitar: "));
        node.adminRemoveWorker(id);
        break;
      }

      case "7": {
        const nombre = (await prompt("Nombre paciente: ")).trim();
        const edad = Number(await prompt("Edad (número o vacío): ")) || null;
        const sexo = (await prompt("Sexo (opcional): ")).trim();
        node.adminAddPatient(nombre, edad, sexo);
        break;
      }

      case "8": {
        const id = Number(await prompt("ID paciente a quitar: "));
        node.adminRemovePatient(id);
        break;
      }

      case "9": {
        const rows = db.all("SELECT * FROM DOCTORES ORDER BY id");
        console.table(rows);
        break;
      }

      case "10": {
        const rows = db.all("SELECT * FROM CAMAS ORDER BY id");
        console.table(rows);
        break;
      }

      case "11": {
        const rows = db.all("SELECT * FROM PACIENTES ORDER BY id");
        console.table(rows);
        break;
      }

      case "12": {
        node.listVisits();
        break;
      }

      case "13": {
        node.showWalLog();
        break;
      }

      case "14": {
        const folder = (await prompt("Carpeta de WAL a importar (ej: ./outgoing_wal): ")).trim();
        node.importWalFromFolder(folder || "./outgoing_wal");
        break;
      }

      case "15": {
        console.log("Forzando elección de nuevo líder...");
        node.startElection?.();
        break;
      }

      case "16": {
        console.log("Líder actual: ", node.getLeaderId());
        break;
      }

      case "17": {
        exportarLogs(db, config.nodeId);
        break;
      }

      default:
        console.log("Opción inválida");
    }
  }
}

loop();
