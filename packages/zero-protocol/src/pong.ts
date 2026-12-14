import * as v from '../../shared/src/valita.ts';

const pongBodySchema = v.object({
  /**
   * The `id` of the ping this pong answers. Absent from unprompted keepalive
   * pongs. Clients since 0.22 parse server messages in passthrough mode, so
   * older clients ignore it.
   */
  id: v.number().optional(),
});
export const pongMessageSchema = v.tuple([v.literal('pong'), pongBodySchema]);

export type PongMessage = v.Infer<typeof pongMessageSchema>;
