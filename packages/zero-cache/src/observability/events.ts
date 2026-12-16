import {gzip} from 'node:zlib';
import type {LogContext} from '@rocicorp/logger';
import {CloudEvent, HTTP} from 'cloudevents';
import {nanoid} from 'nanoid';
import {stringify} from '../../../shared/src/bigint-json.ts';
import {isJSONValue, type JSONObject} from '../../../shared/src/json.ts';
import {must} from '../../../shared/src/must.ts';
import {promiseVoid} from '../../../shared/src/resolved-promises.ts';
import {resolver} from '../../../shared/src/resolver.ts';
import {sleep} from '../../../shared/src/sleep.ts';
import * as v from '../../../shared/src/valita.ts';
import {type ZeroEvent} from '../../../zero-events/src/index.ts';
import type {NormalizedZeroConfig} from '../config/normalize.ts';

const MAX_PUBLISH_ATTEMPTS = 6;
const INITIAL_PUBLISH_BACKOFF_MS = 500;
// Bounds each attempt, so that a sink that accepts the connection but never
// answers can't block callers of publishCriticalEvent() indefinitely. With the
// backoff, a publish takes at most about 6 * 5 + 15.5 = 45.5 seconds.
const PUBLISH_ATTEMPT_TIMEOUT_MS = 5000;

/**
 * A response that the sink would give again if the event were resent
 * (a 4xx other than 408 and 429), so the event is not retried.
 */
class NonRetryableResponseError extends Error {
  readonly name = 'NonRetryableResponseError';
}

type PublisherFn = (lc: LogContext, event: ZeroEvent) => Promise<void>;

let publishFn: PublisherFn = (lc, {type}) => {
  lc.warn?.(
    `Cannot publish "${type}" event before initEventSink(). ` +
      `This is only expected in unit tests.`,
  );
  return promiseVoid;
};

const attributeValueSchema = v.union(v.string(), v.number(), v.boolean());

const eventSchema = v.record(attributeValueSchema);

type PartialEvent = v.Infer<typeof eventSchema>;

// Note: This conforms to the format of the knative K_CE_OVERRIDES binding:
// https://github.com/knative/eventing/blob/main/docs/spec/sources.md#sinkbinding
const extensionsObjectSchema = v.object({extensions: eventSchema});

async function base64gzip(str: string): Promise<string> {
  const {promise: gzipped, resolve, reject} = resolver<Buffer>();
  gzip(Buffer.from(str), (err, buf) => (err ? reject(err) : resolve(buf)));
  return (await gzipped).toString('base64');
}

/**
 * Initializes a per-process event sink according to the cloud event
 * parameters in the ZeroConfig. This must be called at the beginning
 * of the process, before any ZeroEvents are generated / published.
 */
export function initEventSink(
  lc: LogContext,
  {taskID, cloudEvent}: Pick<NormalizedZeroConfig, 'taskID' | 'cloudEvent'>,
  attemptTimeoutMs = PUBLISH_ATTEMPT_TIMEOUT_MS, // Overridden in tests.
) {
  const sinkURI = cloudEvent.sink ?? envValue(cloudEvent.sinkEnv);
  if (!sinkURI) {
    // The default implementation just outputs the events to logs.
    publishFn = (lc, event) => {
      lc.info?.(`ZeroEvent: ${event.type}`, event);
      return promiseVoid;
    };
    return;
  }

  let overrides: PartialEvent = {};

  const overridesJSON =
    cloudEvent.extensionOverrides ?? envValue(cloudEvent.extensionOverridesEnv);
  if (overridesJSON) {
    const {extensions} = v.parse(
      JSON.parse(overridesJSON),
      extensionsObjectSchema,
    );
    overrides = extensions;
  }

  async function createCloudEvent(event: ZeroEvent) {
    const {type, time} = event;
    const json = stringify(event);
    const data = await base64gzip(json);

    return new CloudEvent({
      id: nanoid(),
      source: taskID,
      type,
      time,
      // Pass `data` as text/plain to prevent intermediaries from
      // base64-decoding it. It is the responsibility of the final processor
      // to recognize that datacontentencoding === "gzip" and unpack the
      // `data` accordingly before parsing it.
      datacontenttype: 'text/plain',
      datacontentencoding: 'gzip',
      data,
      ...overrides,
    });
  }

  lc.debug?.(`Publishing ZeroEvents to ${sinkURI}`);

  publishFn = async (lc, event) => {
    let cloudEvent: CloudEvent<string>;
    try {
      cloudEvent = await createCloudEvent(event);
    } catch (e) {
      lc.error?.(`Error creating CloudEvent ${event.type}`, e);
      return;
    }
    lc.debug?.(`Publishing CloudEvent: ${cloudEvent.type}`);

    for (let i = 0; i < MAX_PUBLISH_ATTEMPTS; i++) {
      if (i > 0) {
        // exponential backoff on retries
        await sleep(INITIAL_PUBLISH_BACKOFF_MS * 2 ** (i - 1));
      }
      try {
        await send(sinkURI, cloudEvent, attemptTimeoutMs);
        // Avoid logging the (possibly large and) unreadable data field.
        const {data: _, ...event} = cloudEvent;
        lc.info?.(`Published CloudEvent: ${cloudEvent.type}`, {event});
        return;
      } catch (e) {
        if (e instanceof NonRetryableResponseError) {
          lc.error?.(`Sink rejected ${cloudEvent.type}. Not retrying.`, e);
          return;
        }
        lc.warn?.(`Error publishing ${cloudEvent.type} (attempt ${i + 1})`, e);
      }
    }
    lc.warn?.(
      `Dropped ${cloudEvent.type} after ${MAX_PUBLISH_ATTEMPTS} attempts`,
    );
  };
}

/**
 * The value of the named environment variable, which must be set if a name is
 * given. Without a name, there is nothing to read.
 */
function envValue(name: string | undefined): string | undefined {
  return name === undefined
    ? undefined
    : must(process.env[name], `${name} is not set`);
}

/**
 * Sends the event in binary mode. Only a 2xx response counts as delivered:
 * a 5xx, 408 or 429 response, a timeout or a connection error throws an
 * Error to be retried, and any other response throws a
 * {@link NonRetryableResponseError}. (The `cloudevents` package's
 * `httpTransport` resolves on any response and has no timeout.)
 */
async function send(
  sinkURI: string,
  event: CloudEvent<string>,
  timeoutMs: number,
): Promise<void> {
  const message = HTTP.binary(event);
  const headers: Record<string, string> = {};
  for (const [name, value] of Object.entries(message.headers)) {
    if (value !== undefined) {
      headers[name] = Array.isArray(value) ? value.join(', ') : String(value);
    }
  }
  const signal = AbortSignal.timeout(timeoutMs);
  const res = await fetch(sinkURI, {
    method: 'POST',
    headers,
    body: String(message.body),
    signal,
  });
  // Read the body, within the same timeout, to release the connection.
  const text = await res.text();
  if (res.ok) {
    return;
  }
  const error = `${res.status} ${res.statusText}${
    text ? `: ${text.slice(0, 200)}` : ''
  }`;
  if (res.status >= 500 || res.status === 408 || res.status === 429) {
    throw new Error(error);
  }
  throw new NonRetryableResponseError(error);
}

export function initEventSinkForTesting(sink: ZeroEvent[], now = new Date()) {
  publishFn = (lc, event) => {
    lc.info?.(`Testing event sink received ${event.type} event`, event);
    // Replace the default Date.now() with the test instance for determinism.
    sink.push({...event, time: now.toISOString()});
    return promiseVoid;
  };
}

export function publishEvent<E extends ZeroEvent>(lc: LogContext, event: E) {
  void publishFn(lc, event);
}

export async function publishCriticalEvent<E extends ZeroEvent>(
  lc: LogContext,
  event: E,
) {
  await publishFn(lc, event);
}

export function makeErrorDetails(e: unknown): JSONObject {
  const err = e instanceof Error ? e : new Error(String(e));
  const errorDetails: JSONObject = {
    name: err.name,
    message: err.message,
    stack: err.stack,
    cause: err.cause ? makeErrorDetails(err.cause) : undefined,
  };
  // Include any enumerable properties (e.g. of Error subtypes).
  for (const [field, value] of Object.entries(err)) {
    if (isJSONValue(value, [])) {
      errorDetails[field] = value;
    }
  }
  return errorDetails;
}
