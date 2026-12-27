import type { Source } from './media';

export type MediaPermissions = Record<Source, boolean>;

export interface Meeting {
  meeting_id: string;
  title: string;
  default_permissions: MediaPermissions;
  states: { meeting_state: 'scheduled' | 'live' | 'ended' | 'cancelled' };
}

interface Page {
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
  constructor(message: string, readonly expired = false, readonly status?: number) {
    super(message);
  }
}

// Пропуск существует только в памяти вкладки. Не пересылаем его при редиректе
// и не подставляем адрес SFU из join в адресную строку браузера.
export class Api {
  constructor(private token: string) {}

  private async request<T>(path: string, method = 'GET', body?: object): Promise<T> {
    const headers: Record<string, string> = { Authorization: `Bearer ${this.token}` };
    if (body) headers['Content-Type'] = 'application/json';

    const response = await fetch(`/v1/meetings${path}`, {
      method,
      headers,
      body: JSON.stringify(body),
      cache: 'no-store',
      redirect: 'error',
      credentials: 'omit',
      signal: AbortSignal.timeout(15_000),
    });

    if (response.status === 401) {
      this.token = '';
      throw new RequestError('Пропуск не принят. Проверьте код или запросите новый пропуск.', true, 401);
    }

    if (!response.ok) {
      const problem = await response.json();
      throw new RequestError(problem.error.message, false, response.status);
    }

    return response.status === 204 ? undefined as T : response.json();
  }

  // Только для отображения после успешного запроса списка. Подпись и права
  // проверяет Go API при каждом действии, в том числе перед выдачей LiveKit JWT.
  profile(): { sub: string; organizer?: boolean } {
    const payload = this.token.split('.')[1].replaceAll('-', '+').replaceAll('_', '/');
    return JSON.parse(atob(payload));
  }

  list(cursor?: string): Promise<Page> {
    return this.request(cursor ? `?cursor=${encodeURIComponent(cursor)}` : '');
  }

  create(title: string, defaultPermissions: MediaPermissions): Promise<Meeting> {
    return this.request('', 'POST', { title, default_permissions: defaultPermissions });
  }

  transition(meeting: Meeting, action: 'start' | 'end'): Promise<Meeting> {
    return this.request(`/${meeting.meeting_id}/${action}`, 'POST');
  }

  join(meeting: Meeting): Promise<Connection> {
    return this.request(`/${meeting.meeting_id}/join`, 'POST', {});
  }

}
