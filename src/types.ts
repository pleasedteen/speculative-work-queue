/** Shared types for the queue service and worker. */

export interface SubmitCaseInput {
  caseId?: string;
  name: string;
  params?: Record<string, unknown>;
}

export interface CaseListEntry {
  caseId: string;
  name: string;
  status: 'pending' | 'completed';
  createdAt: number;
  finalizedAt: number | null;
  final: FinalResult | null;
  validReplicas: number;
  totalReplicas: number;
}

export interface CaseSummary {
  caseId: string;
  name: string;
  params: Record<string, unknown>;
  status: 'pending' | 'completed';
  createdAt: number;
  finalizedAt: number | null;
  final: FinalResult | null;
  replicas: ReplicaView[];
}

export interface FinalResult {
  replicaId: string;
  workerId: string;
  status: 'success' | 'failure';
  result: unknown;
  savedAt: number;
}

export interface ReplicaView {
  replicaId: string;
  workerId: string;
  attempt: number;
  claimedAt: number;
  ageMs: number;
  leaseMs: number;
  leaseExpiresAt: number;
  lastHeartbeatAt: number;
  valid: boolean;
  outcome: 'active' | 'expired' | 'saved' | 'superseded';
}

export interface ClaimedReplica {
  replicaId: string;
  caseId: string;
  name: string;
  params: Record<string, unknown>;
  attempt: number;
  workerId: string;
  claimedAt: number;
  leaseMs: number;
  leaseExpiresAt: number;
}

export interface HeartbeatResult {
  replicaId: string;
  caseId: string;
  leaseMs: number;
  leaseExpiresAt: number;
  caseStatus: 'pending' | 'completed';
}

export interface QueueConfigView {
  rerunThresholdMs: number;
  defaultLeaseMs: number;
  maxValidReplicas: number;
}

export interface QueueStats {
  pendingCases: number;
  completedCases: number;
  validReplicas: number;
  totalReplicas: number;
}
