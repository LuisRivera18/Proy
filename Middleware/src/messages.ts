// FILE: src/messages.ts
export type MessageType =
  | "HEARTBEAT"
  | "HEARTBEAT_REQUEST"
  | "ELECTION"
  | "ELECTION_OK"
  | "NEW_LEADER"
  | "REPL_OP"
  | "REPL_ACK"
  | "CLIENT_CREATE_VISIT"
  | "CLIENT_CLOSE_VISIT"
  | "CLIENT_ADMIN";

export interface BaseMessage {
  type: MessageType;
  fromId: number;
  term?: number;
}

export interface HeartbeatMessage extends BaseMessage {
  type: "HEARTBEAT";
}

export interface HeartbeatRequestMessage extends BaseMessage {
  type: "HEARTBEAT_REQUEST";
}

export interface ElectionMessage extends BaseMessage {
  type: "ELECTION";
  term: number;
}

export interface ElectionOkMessage extends BaseMessage {
  type: "ELECTION_OK";
  term?: number;
}

export interface NewLeaderMessage extends BaseMessage {
  type: "NEW_LEADER";
  leaderId: number;
  term: number;
}

export interface ReplOpMessage extends BaseMessage {
  type: "REPL_OP";
  opId: number;
  op: any;
}

export interface ReplAckMessage extends BaseMessage {
  type: "REPL_ACK";
  opId: number;
  ok: boolean;
}

export interface ClientCreateVisitMessage extends BaseMessage {
  type: "CLIENT_CREATE_VISIT";
  payload: {
    pacienteId: number;
    trabajadorSocialId: number;
    sala: string;
  };
}

export interface ClientCloseVisitMessage extends BaseMessage {
  type: "CLIENT_CLOSE_VISIT";
  payload: { visitId: number };
}

export interface ClientAdminMessage extends BaseMessage {
  type: "CLIENT_ADMIN";
  payload: {
    action: string; 
    data: any;
  };
}

export type Message =
  | HeartbeatMessage
  | HeartbeatRequestMessage
  | ElectionMessage
  | ElectionOkMessage
  | NewLeaderMessage
  | ReplOpMessage
  | ReplAckMessage
  | ClientCreateVisitMessage
  | ClientCloseVisitMessage
  | ClientAdminMessage;