export type Item = { sku: string; quantity: number; price: number };

export type Order = { orderId: string; customer: string; items: Item[] };

export type StockRequest = { items: Item[] };

export type Reservation = { reservation: string };

export type RiskRequest = { customer: string };

export type Risk = { score: number };

export type Charge = { total: number };

export type Payment = { receipt: string };

export type Shipment = { tracking: string };

export type Done = Record<string, never>;
