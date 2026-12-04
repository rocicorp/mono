/**
 * The session token in the `jwt` cookie, issued after a GitHub OAuth login.
 *
 * zbugs both issues and verifies these tokens, so there is no reason for the
 * key to be asymmetric. It is an HMAC (HS256) over `AUTH_SECRET`, which keeps
 * the token small and, unlike an RSA signature, out of reach of a future
 * quantum computer.
 *
 * `AUTH_SECRET` deliberately has no `VITE_` prefix: Vite inlines `VITE_`
 * variables into the client bundle, which would hand out the signing key.
 */
import {jwtVerify, SignJWT} from 'jose';
import {jwtDataSchema, type JWTData} from '../shared/auth.ts';

const MIN_SECRET_BYTES = 32;

function authSecret(): Uint8Array {
  const secret = process.env.AUTH_SECRET;
  if (!secret) {
    throw new Error(
      'AUTH_SECRET is not set. Generate one with `openssl rand -base64 32`.',
    );
  }
  const byteLength = Buffer.byteLength(secret);
  if (byteLength < MIN_SECRET_BYTES) {
    throw new Error(
      `AUTH_SECRET must be at least ${MIN_SECRET_BYTES} bytes, got ${byteLength}. ` +
        'Generate one with `openssl rand -base64 32`.',
    );
  }
  return Buffer.from(secret);
}

export async function signLoginToken(payload: JWTData): Promise<string> {
  const secret = authSecret();
  return await new SignJWT(payload)
    .setProtectedHeader({alg: 'HS256'})
    .setExpirationTime('30days')
    .sign(secret);
}

export async function verifyLoginToken(token: string): Promise<JWTData> {
  const secret = authSecret();
  return jwtDataSchema.parse(
    (await jwtVerify(token, secret, {algorithms: ['HS256']})).payload,
  );
}
