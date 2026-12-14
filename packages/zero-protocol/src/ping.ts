import * as v from '../../shared/src/valita.ts';

const pingBodySchema = v.object({
  /**
   * Echoed back in the `pong` that answers this ping, so the client can tell
   * that answer apart from the unprompted keepalive pongs zero-cache sends.
   * zero-cache echoes it now; clients will start sending it with the next
   * `PROTOCOL_VERSION` bump, so that every server they reach echoes it.
   */
  id: v.number().optional(),
});
export const pingMessageSchema = v.tuple([v.literal('ping'), pingBodySchema]);

export type PingMessage = v.Infer<typeof pingMessageSchema>;
