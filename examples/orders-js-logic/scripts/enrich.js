/// <reference path="./siroq.d.ts" />

/**
 * Enrichit une commande avec les totaux HT/TTC et classe son niveau (VIP / STD).
 * Hot-reloadée dynamiquement dans le bundle ZIP sans recompiler Siroq.
 *
 * @param {SiroqExchange} exchange
 */
export function process(exchange) {
  const order = exchange.json();
  if (!Array.isArray(order.items) || order.items.length === 0) {
    throw new Error("order must contain at least one item");
  }

  const vatRate = Number(exchange.prop("vat.rate") || 0.2);
  const totalHT = order.items.reduce((sum, item) => sum + item.qty * item.price, 0);
  const totalTTC = Math.round(totalHT * (1 + vatRate) * 100) / 100;

  order.totalHT = totalHT;
  order.totalTTC = totalTTC;
  order.tier = totalHT >= 1000 ? "VIP" : "STD";

  exchange.setHeader("X-Order-Tier", order.tier);
  exchange.setJson(order);
}
