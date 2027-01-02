/** A key or value to send: text, which is sent as UTF-8, or bytes. */
export type Key = string | Uint8Array;

/** Copies text or bytes into a `Buffer`. */
export function bytes(value: Key): Buffer { return Buffer.from(value); }
