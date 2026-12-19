/** Anything with zod's `safeParse` or a throwing `parse` (zod, valibot adapters, arktype, hand-written). */
export type SchemaLike =
  | { safeParse(data: unknown): { success: boolean } }
  | { parse(data: unknown): unknown };

/**
 * Build a `validate` option from per-event schemas.
 *
 * @example
 * new SharedEventSource(url, {
 *   validate: fromSchemas({ 'order.created': OrderSchema, price: z.number() }),
 * });
 *
 * Events without a schema are accepted unless `unknown: 'reject'` (strict allow-list).
 */
export function fromSchemas(
  schemas: Record<string, SchemaLike>,
  options: { unknown?: 'allow' | 'reject' } = {},
): (event: string, data: unknown) => boolean {
  const map = new Map(Object.entries(schemas)); // a Map: hostile names like `__proto__` are just keys
  return (event, data) => {
    const schema = map.get(event);
    if (!schema) return options.unknown !== 'reject';
    if ('safeParse' in schema) return schema.safeParse(data).success;
    try {
      schema.parse(data);
      return true;
    } catch {
      return false;
    }
  };
}
