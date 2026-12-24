/**
 * TLS as MySQL clients prefer it: encrypted when the server offers it, without checking its certificate. Each caller
 * gets its own object because mysql2 writes to it.
 */
export function preferredMySqlTls(): { rejectUnauthorized: boolean } {
  return { rejectUnauthorized: false };
}

/** Tells whether a connection failed only because the server cannot use TLS. */
export function serverLacksTls(error: unknown): boolean {
  const code = (error as { readonly code?: unknown } | null)?.code;
  return code === 'HANDSHAKE_NO_SSL_SUPPORT' || code === 'HANDSHAKE_SSL_ERROR';
}
