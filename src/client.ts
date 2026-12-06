import type {
  CaseListEntry,
  CaseSummary,
  ClaimedReplica,
  HeartbeatResult,
  QueueConfigView,
  QueueStats,
  SubmitCaseInput,
} from './types';

export class ApiError extends Error {
  constructor(
    public readonly status: number,
    public readonly code: string,
    message: string,
    public readonly details?: unknown,
  ) {
    super(message);
    this.name = 'ApiError';
  }
}

interface ErrorBody {
  error?: { code?: string; message?: string; details?: unknown };
}

export class QueueClient {
  constructor(private readonly baseUrl: string) {}

  async request<T>(method: string, path: string, body?: unknown): Promise<T> {
    let response: Response;
    try {
      response = await fetch(`${this.baseUrl}${path}`, {
        method,
        headers: body === undefined ? undefined : { 'content-type': 'application/json' },
        body: body === undefined ? undefined : JSON.stringify(body),
      });
    } catch (err) {
      throw new ApiError(0, 'network_error', `cannot reach queue at ${this.baseUrl}: ${String(err)}`);
    }
    const text = await response.text();
    let parsed: unknown = undefined;
    if (text) {
      try {
        parsed = JSON.parse(text);
      } catch {
        parsed = undefined;
      }
    }
    if (!response.ok) {
      const errorBody = parsed as ErrorBody | undefined;
      throw new ApiError(
        response.status,
        errorBody?.error?.code ?? 'http_error',
        errorBody?.error?.message ?? `HTTP ${response.status}`,
        errorBody?.error?.details,
      );
    }
    return parsed as T;
  }

  submitCase(input: SubmitCaseInput): Promise<CaseSummary> {
    return this.request('POST', '/cases', input);
  }

  getCase(caseId: string): Promise<CaseSummary> {
    return this.request('GET', `/cases/${encodeURIComponent(caseId)}`);
  }

  listCases(): Promise<{ cases: CaseListEntry[] }> {
    return this.request('GET', '/cases');
  }

  config(): Promise<QueueConfigView> {
    return this.request('GET', '/config');
  }

  stats(): Promise<QueueStats> {
    return this.request('GET', '/stats');
  }

  async claim(workerId: string, leaseMs: number): Promise<ClaimedReplica | null> {
    const body = await this.request<{ replica: ClaimedReplica | null }>('POST', '/claim', {
      workerId,
      leaseMs,
    });
    return body.replica;
  }

  heartbeat(replicaId: string): Promise<HeartbeatResult> {
    return this.request('POST', '/heartbeat', { replicaId });
  }

  saveResult(replicaId: string, status: 'success' | 'failure', result: unknown): Promise<unknown> {
    return this.request('POST', '/results', { replicaId, status, result });
  }
}
