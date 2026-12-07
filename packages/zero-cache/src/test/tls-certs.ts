import {execFileSync} from 'node:child_process';
import {mkdtempSync, readFileSync, rmSync, writeFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';

export type TestCert = {
  /** The certificate, as PEM. */
  cert: string;
  /** Its private key, as PEM. */
  key: string;
  certFile: string;
  keyFile: string;
};

export type TestCerts = {
  /** The certificate of the CA that issued the other certificates, as PEM. */
  ca: string;
  caFile: string;
  /** Valid for `localhost`, `127.0.0.1` and `::1`. */
  localhost: TestCert;
  /** Valid for `replication-manager.test` only. */
  otherHost: TestCert;
  /** Deletes the files. */
  cleanup: () => void;
};

/**
 * Generates throwaway certificates with the `openssl` command, so that no
 * private key is checked in.
 */
export function createTestCerts(): TestCerts {
  const dir = mkdtempSync(join(tmpdir(), 'zero-cache-test-certs-'));
  const path = (name: string) => join(dir, name);
  const openssl = (...args: string[]) =>
    execFileSync('openssl', args, {cwd: dir, stdio: 'pipe'});

  writeFileSync(
    path('ca.cnf'),
    [
      '[req]',
      'distinguished_name = dn',
      'prompt = no',
      'x509_extensions = v3_ca',
      '[dn]',
      'CN = zero-cache test CA',
      '[v3_ca]',
      'basicConstraints = critical,CA:TRUE',
      'keyUsage = critical,keyCertSign',
    ].join('\n'),
  );
  openssl(
    ...['req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '2'],
    ...['-config', 'ca.cnf', '-keyout', 'ca.key', '-out', 'ca.pem'],
  );

  function issue(name: string, subjectAltName: string): TestCert {
    writeFileSync(
      path(`${name}.cnf`),
      [
        '[req]',
        'distinguished_name = dn',
        'prompt = no',
        '[dn]',
        `CN = ${name}`,
      ].join('\n'),
    );
    writeFileSync(path(`${name}.ext`), `subjectAltName = ${subjectAltName}\n`);
    openssl(
      ...['req', '-new', '-newkey', 'rsa:2048', '-nodes'],
      ...['-config', `${name}.cnf`],
      ...['-keyout', `${name}.key`, '-out', `${name}.csr`],
    );
    openssl(
      ...['x509', '-req', '-days', '2', '-in', `${name}.csr`],
      ...['-CA', 'ca.pem', '-CAkey', 'ca.key', '-CAcreateserial'],
      ...['-extfile', `${name}.ext`, '-out', `${name}.pem`],
    );
    const certFile = path(`${name}.pem`);
    const keyFile = path(`${name}.key`);
    return {
      cert: readFileSync(certFile, 'utf8'),
      key: readFileSync(keyFile, 'utf8'),
      certFile,
      keyFile,
    };
  }

  const caFile = path('ca.pem');
  return {
    ca: readFileSync(caFile, 'utf8'),
    caFile,
    localhost: issue('localhost', 'DNS:localhost,IP:127.0.0.1,IP:::1'),
    otherHost: issue('other-host', 'DNS:replication-manager.test'),
    cleanup: () => rmSync(dir, {recursive: true, force: true}),
  };
}
