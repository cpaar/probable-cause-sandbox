export interface Order {
  orderId: string;
  customerId: string;
  amountCents: number;
  currency: string;
  createdAt: string;
}

/** Parse and validate one message. Throws with the reason when it is not a valid order. */
export function parseOrder(raw: string): Order {
  const o = JSON.parse(raw) as Partial<Order>;
  for (const key of ["orderId", "customerId", "currency", "createdAt"] as const) {
    if (typeof o[key] !== "string") throw new Error(`invalid order: "${key}" must be a string`);
  }
  if (!Number.isInteger(o.amountCents)) {
    throw new Error('invalid order: "amountCents" must be an integer');
  }
  return o as Order;
}
