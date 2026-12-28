export const validID = (value: string) => /^[A-Za-z0-9_-]{1,128}$/.test(value);
export const normalizeDisplayName = (value: string): string => value.replace(/^\p{White_Space}+|\p{White_Space}+$/gu, '');
export const validDisplayName = (value: unknown): value is string => typeof value === 'string'
  && value === normalizeDisplayName(value) && [...value].length >= 1 && [...value].length <= 64
  && !/[\p{Cc}\p{Zl}\p{Zp}\ud800-\udfff\u061c\u200e\u200f\u202a-\u202e\u2066-\u2069]/u.test(value);

export function participantLabel(id: string, names?: Readonly<Record<string, string>>, fallback?: string): string {
  return names && Object.hasOwn(names, id)
    ? `${names[id]} · ${id.startsWith('acct_') || id.startsWith('anon_') ? '' : 'гость '}${id.slice(-6)}`
    : fallback?.trim() || id;
}
