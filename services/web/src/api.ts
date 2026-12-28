import type { Source } from './media';
import { validID } from './identity';

export type MediaPermissions = Record<Source, boolean>;

export function cookieContext() {
  const host = new URL(location.origin).hostname;
  return location.protocol === 'https:' || location.protocol === 'http:'
    && (host === 'localhost' || host === '[::1]' || /^127(?:\.\d{1,3}){3}$/.test(host));
}

export type BrowserSession = {
  session_id: string;
  sub: string;
  display_name: string;
  expires_at: string;
} & ({ kind: 'account' } | { kind: 'anonymous'; meeting_id: string });

export type Bootstrap = {
  allow_anonymous_meetings: boolean;
  account: BrowserSession | null;
  anonymous: BrowserSession | null;
};

export interface Meeting {
  meeting_id: string;
  title: string;
  default_permissions: MediaPermissions;
  states: { meeting_state: 'scheduled' | 'live' | 'ended' | 'cancelled' };
}

export type LobbyEvent = { type: 'sync' } | { type: 'state'; meeting_id: string; meeting_state: Meeting['states']['meeting_state'] };
export interface Page {
  items: Meeting[];
  next_cursor: string | null;
}

export interface Connection {
  node_id: string;
  ws_url: string;
  token: string;
  audio_mode: 'native';
}

export class RequestError extends Error {
  constructor(message: string, readonly expired = false, readonly status?: number, readonly code?: string) {
    super(message);
  }
}

// Пропуск существует только в памяти вкладки. Не пересылаем его при редиректе
// и не подставляем адрес SFU из join в адресную строку браузера.
export class Api {
  private expired = false;

  constructor(private credential: string | BrowserSession) {}

  static session(): Promise<Bootstrap> {
    return Api.http('/auth/session', 'POST', {}, undefined, true);
  }

  static async register(email: string, password: string, displayName: string): Promise<Api> {
    return new Api(await Api.http<BrowserSession>('/auth/register', 'POST',
      { email, password, display_name: displayName }, undefined, true));
  }

  static async login(email: string, password: string): Promise<Api> {
    return new Api(await Api.http<BrowserSession>('/auth/login', 'POST', { email, password }, undefined, true));
  }

  static async anonymous(title: string, displayName: string, defaults: MediaPermissions): Promise<Api> {
    if (!globalThis.navigator?.locks) {
      throw new RequestError('Для создания без регистрации нужен современный браузер с поддержкой Web Locks.');
    }
    return navigator.locks.request('vks-anonymous-create', async () => {
      const prepared = await Api.http<{ session_id: string }>('/auth/prepare-anonymous', 'POST', {}, undefined, true);
      return new Api(await Api.http<BrowserSession>('/anonymous-meetings', 'POST',
        { display_name: displayName, title, default_permissions: defaults }, undefined, true, prepared.session_id));
    });
  }

  async logout(): Promise<void> {
    if (typeof this.credential === 'string' || this.credential.kind !== 'account') return;
    if (this.expired) throw new RequestError('Срок входа истёк. Войдите снова.', true, 401);
    try {
      await Api.http('/auth/logout', 'POST', {}, this.credential);
      this.expired = true;
    } catch (error) {
      if (error instanceof RequestError && error.expired) this.expired = true;
      throw error;
    }
  }

  static async guest(meetingID: string, displayName: string): Promise<Api> {
    const response = await Api.http<{ token: string }>(`/meetings/${encodeURIComponent(meetingID)}/guest`, 'POST', { display_name: displayName });
    return new Api(response.token);
  }

  private static async http<T>(
    path: string, method = 'GET', body?: object, credential?: string | BrowserSession,
    cookie = false, preparedSession?: string,
  ): Promise<T> {
    cookie ||= typeof credential === 'object';
    if (cookie && !cookieContext()) {
      throw new RequestError('Для входа откройте страницу через HTTPS или на localhost/loopback.');
    }
    const headers: Record<string, string> = {};
    if (typeof credential === 'string') headers.Authorization = `Bearer ${credential}`;
    else if (credential) headers['X-VKS-Session'] = credential.session_id;
    if (preparedSession) headers['X-VKS-Session'] = preparedSession;
    if (body) headers['Content-Type'] = 'application/json';

    const response = await fetch(`/v1${path}`, {
      method,
      headers,
      body: JSON.stringify(body),
      cache: 'no-store',
      redirect: 'error',
      credentials: cookie ? 'same-origin' : 'omit',
      ...(cookie ? { referrerPolicy: 'same-origin' as const, referrer: location.origin + '/' } : {}),
      signal: AbortSignal.timeout(15_000),
    });

    if (!response.ok) {
      const problem = await response.json();
      const code: string | undefined = problem.error.code;
      const expired = response.status === 401 && credential !== undefined;
      const message = expired ? 'Срок входа истёк. Войдите снова.'
        : response.status === 429 ? 'Слишком много запросов. Повторите позже.' : problem.error.message;
      throw new RequestError(message, expired, response.status, code);
    }

    return response.status === 204 ? undefined as T : response.json();
  }

  // Только для отображения после успешного запроса списка. Подпись и права
  // проверяет Go API при каждом действии, в том числе перед выдачей LiveKit JWT.
  profile(): { sub: string; organizer?: boolean; display_name?: string; kind?: BrowserSession['kind']; meeting_id?: string } {
    if (typeof this.credential !== 'string') return this.credential;
    const payload = this.credential.split('.')[1].replaceAll('-', '+').replaceAll('_', '/');
    return JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(Uint8Array.from(atob(payload), c => c.charCodeAt(0))));
  }

  private async request<T>(path: string, method = 'GET', body?: object): Promise<T> {
    if (this.expired) throw new RequestError('Срок входа истёк. Войдите снова.', true, 401);
    try { return await Api.http<T>(`/meetings${path}`, method, body, this.credential); }
    catch (error) {
      if (error instanceof RequestError && error.expired) this.expired = true;
      throw error;
    }
  }

  watchLobby(onEvent: (event: LobbyEvent) => void | Promise<void>, onDisconnect: (expired: boolean) => void): () => void {
    let stopped = false;
    let socket: WebSocket | undefined;
    let retry: number | undefined;
    let syncTimer: number | undefined;
    let attempt = 0;
    let generation = 0;
    const clear = () => {
      window.clearTimeout(syncTimer);
      syncTimer = undefined;
    };
    const detach = () => {
      clear();
      if (socket) {
        socket.onopen = socket.onmessage = socket.onclose = socket.onerror = null;
        socket.close();
        socket = undefined;
      }
    };
    const fail = (expired = false) => {
      if (stopped) return;
      generation++;
      detach();
      if (expired) { stopped = true; this.expired = true; }
      onDisconnect(expired);
      if (!stopped && retry === undefined) {
        const delay = Math.min(15, 2 ** Math.min(attempt++, 4)) * 1000 * (1 + Math.random() * .2);
        retry = window.setTimeout(() => { retry = undefined; connect(); }, delay);
      }
    };
    const connect = () => {
      if (stopped) return;
      if (this.expired) { fail(true); return; }
      const current = ++generation;
      let synced = false;
      const ws = new WebSocket(`${location.protocol === 'https:' ? 'wss:' : 'ws:'}//${location.host}/v1/lobby`);
      socket = ws;
      const active = () => !stopped && current === generation;
      ws.onopen = () => {
        if (!active()) return;
        if (this.expired) { fail(true); return; }
        ws.send(JSON.stringify(typeof this.credential === 'string'
          ? { type: 'auth', token: this.credential }
          : { type: 'session', session_id: this.credential.session_id }));
        syncTimer = window.setTimeout(() => { if (active()) fail(); }, 10_000);
      };
      ws.onmessage = message => {
        if (!active()) return;
        let event: LobbyEvent;
        try {
          const value = JSON.parse(message.data);
          if (!value || Array.isArray(value) || typeof value !== 'object') throw new Error();
          const fields = Object.keys(value);
          if (value.type === 'sync' && fields.length === 1) {
            synced = true;
            clear();
          } else if (synced && value.type === 'state' && fields.length === 3
            && fields.every(key => ['type', 'meeting_id', 'meeting_state'].includes(key))
            && typeof value.meeting_id === 'string' && validID(value.meeting_id)
            && ['scheduled', 'live', 'ended', 'cancelled'].includes(value.meeting_state)) {
            // State keeps flowing while the REST sync promise is pending.
          } else throw new Error();
          event = value;
        } catch { fail(); return; }
        Promise.resolve().then(() => active() ? onEvent(event) : undefined).then(() => {
          if (active() && event.type === 'sync') attempt = 0;
        }, error => {
          if (active()) fail(error instanceof RequestError && error.expired);
        });
      };
      ws.onclose = event => { if (active()) fail(event.code === 4401); };
      ws.onerror = () => { if (active()) fail(); };
    };
    connect();
    return () => {
      stopped = true;
      generation++;
      window.clearTimeout(retry);
      retry = undefined;
      detach();
    };
  }

  list(cursor?: string): Promise<Page> {
    return this.request(cursor ? `?cursor=${encodeURIComponent(cursor)}` : '');
  }

  create(title: string, defaultPermissions: MediaPermissions): Promise<Meeting> {
    return this.request('', 'POST', { title, default_permissions: defaultPermissions });
  }

  transition(meeting: Meeting, action: 'start' | 'end' | 'cancel'): Promise<Meeting> {
    return this.request(`/${meeting.meeting_id}/${action}`, 'POST');
  }

  join(meeting: Meeting): Promise<Connection> {
    return this.request(`/${meeting.meeting_id}/join`, 'POST', {});
  }

}
