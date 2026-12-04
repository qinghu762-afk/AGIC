export class CoordinatorRequestError extends Error {
  constructor(code, message, status) {
    super(message);
    this.name = 'CoordinatorRequestError';
    this.code = code;
    this.status = status;
  }
}

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

export class CoordinatorClient {
  constructor({ baseUrl, token = null, requestTimeoutMs = 40000, retries = 2, logger = () => {} }) {
    this.baseUrl = baseUrl.replace(/\/$/, '');
    this.token = token;
    this.requestTimeoutMs = requestTimeoutMs;
    this.retries = retries;
    this.logger = logger;
  }

  async request(method, pathname, { body, token = this.token, timeoutMs = this.requestTimeoutMs, retry = this.retries } = {}) {
    let lastError = null;
    for (let attempt = 0; attempt <= retry; attempt += 1) {
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), timeoutMs);
      try {
        const response = await fetch(`${this.baseUrl}${pathname}`, {
          method,
          headers: {
            ...(token ? { authorization: `Bearer ${token}` } : {}),
            ...(body === undefined ? {} : { 'content-type': 'application/json' }),
          },
          body: body === undefined ? undefined : JSON.stringify(body),
          signal: controller.signal,
        });
        clearTimeout(timer);

        if (response.status === 204) return null;
        const text = await response.text();
        const payload = text ? JSON.parse(text) : null;

        if (response.ok) return payload;

        if (response.status >= 500 && attempt < retry) {
          lastError = new CoordinatorRequestError(payload?.error || 'SERVER_ERROR', payload?.message || text, response.status);
        } else {
          throw new CoordinatorRequestError(payload?.error || 'HTTP_ERROR', payload?.message || text, response.status);
        }
      } catch (error) {
        clearTimeout(timer);
        if (error instanceof CoordinatorRequestError) {
          if (error.status && error.status < 500) throw error;
          lastError = error;
        } else {
          lastError = new CoordinatorRequestError('NETWORK', error.message || String(error), 0);
        }
        if (attempt >= retry) break;
        this.logger(`request ${method} ${pathname} failed (${lastError.code}), retrying`);
      }
      await sleep(300 * 2 ** attempt + Math.floor(Math.random() * 150));
    }
    throw lastError;
  }

  register(joinToken, body) {
    return this.request('POST', '/v1/workers/register', { body, token: joinToken, retry: 0 });
  }

  heartbeat() {
    return this.request('POST', '/v1/workers/heartbeat', { body: {}, timeoutMs: 15000 });
  }

  lease(waitMs) {
    return this.request('POST', '/v1/workers/lease', {
      body: { waitMs },
      timeoutMs: waitMs + 20000,
      retry: 0,
    });
  }

  renew(jobId, leaseId, ttlMs) {
    return this.request('POST', `/v1/jobs/${jobId}/renew`, { body: { leaseId, ttlMs }, timeoutMs: 15000 });
  }

  reportEvents(jobId, leaseId, events) {
    return this.request('POST', `/v1/jobs/${jobId}/events`, { body: { leaseId, events }, timeoutMs: 20000 });
  }

  complete(jobId, payload) {
    return this.request('POST', `/v1/jobs/${jobId}/complete`, { body: payload, timeoutMs: 30000 });
  }
}
