import { and, eq, sql } from "drizzle-orm";
import { schema, type Db } from "@offerkit/db";
import { emitEvent } from "../events/index.ts";
import { getWorkspaceCurrency } from "./shared.ts";
import type { RedeemResult, VoucherRow } from "./types.ts";

// Public callers must bind the refund to the exact voucher, campaign and amount.
// The original redemption ID is the natural idempotency key for a FULL rollback.
export interface GiftCardRollbackExpectation {
  voucherId: string;
  campaignId: string;
  amount: number;
  currency: string;
}

export async function rollback(
  db: Db,
  redemptionId: string,
  expected?: GiftCardRollbackExpectation,
): Promise<RedeemResult> {
  return db.transaction(async (tx) => {
    const [original] = await tx
      .select()
      .from(schema.redemption)
      .where(eq(schema.redemption.id, redemptionId))
      .limit(1);
    if (!original) {
      return { ok: false, code: "voucher_not_found", message: "Redemption not found" };
    }
    if (original.result !== "SUCCESS") {
      return { ok: false, code: "voucher_disabled", message: "Only SUCCESS redemptions can be rolled back" };
    }

    // Same row lock as redeem() and voucher updates. Read prior rollbacks only
    // AFTER acquiring the lock so concurrent requests cannot both credit value.
    const [voucherRow] = (await tx
      .select()
      .from(schema.voucher)
      .where(eq(schema.voucher.id, original.voucherId))
      .limit(1)
      .for("update")) as VoucherRow[];
    if (!voucherRow) throw new Error("voucher missing during rollback");

    const isGiftCard = voucherRow.type === "GIFT_CARD";
    const amount = original.amount ?? 0;
    const storedCurrency = (
      original.breakdown as { finalOrder?: { currency?: unknown } } | null
    )?.finalOrder?.currency;
    const responseCurrency =
      typeof storedCurrency === "string" ? storedCurrency : await getWorkspaceCurrency(tx);

    if (expected) {
      if (!isGiftCard || voucherRow.id !== expected.voucherId ||
          voucherRow.campaignId !== expected.campaignId || voucherRow.deletedAt) {
        return { ok: false, code: "voucher_not_found", message: "Gift card redemption not found in campaign" };
      }
      if (original.batchId || !Number.isSafeInteger(expected.amount) || expected.amount <= 0 ||
          amount !== expected.amount || storedCurrency !== expected.currency) {
        return { ok: false, code: "validation_failed", message: "Original redemption amount, currency or type does not match" };
      }
      const entries = await tx.select().from(schema.giftCardTransaction).where(and(
        eq(schema.giftCardTransaction.voucherId, voucherRow.id),
        eq(schema.giftCardTransaction.redemptionId, original.id),
      ));
      if (entries.length !== 1 || entries[0]?.reason !== "REDEMPTION" || entries[0]?.delta !== -amount) {
        return { ok: false, code: "validation_failed", message: "Original gift card ledger entry does not match" };
      }
      // Fail closed if an earlier manual change or corruption broke the ledger.
      const [ledger] = await tx.select({ total: sql<string>`coalesce(sum(${schema.giftCardTransaction.delta}), 0)` })
        .from(schema.giftCardTransaction).where(eq(schema.giftCardTransaction.voucherId, voucherRow.id));
      if (voucherRow.giftBalance == null || Number(ledger?.total) !== voucherRow.giftBalance) {
        return { ok: false, code: "validation_failed", message: "Gift card balance does not match ledger; reconciliation required" };
      }
    }

    const prior = await tx.select().from(schema.redemption).where(and(
      eq(schema.redemption.parentRedemptionId, original.id),
      eq(schema.redemption.result, "ROLLBACK"),
    ));
    if (prior.length > 0) {
      const previous = prior[0];
      if (prior.length !== 1 || !previous || previous.voucherId !== voucherRow.id || previous.amount !== original.amount) {
        return { ok: false, code: "validation_failed", message: "Conflicting rollback history; reconciliation required" };
      }
      if (isGiftCard) {
        const entries = await tx.select().from(schema.giftCardTransaction).where(and(
          eq(schema.giftCardTransaction.voucherId, voucherRow.id),
          eq(schema.giftCardTransaction.redemptionId, previous.id),
        ));
        if (entries.length !== 1 || entries[0]?.reason !== "ROLLBACK" || entries[0]?.delta !== amount) {
          return { ok: false, code: "validation_failed", message: "Rollback ledger entry does not match" };
        }
      }
      return { ok: true, redemptionId: previous.id, amount, breakdown: [],
        finalOrder: { amount: 0, currency: responseCurrency }, idempotent: true };
    }

    const restoredBalance = isGiftCard ? (voucherRow.giftBalance ?? 0) + amount : null;
    if (voucherRow.redemptionCount <= 0 || (isGiftCard && (
      voucherRow.giftBalance == null || voucherRow.giftBalance < 0 || !Number.isSafeInteger(amount) ||
      amount <= 0 || restoredBalance == null || restoredBalance > 2_147_483_647
    ))) {
      return { ok: false, code: "validation_failed", message: "Invalid balance or redemption count; reconciliation required" };
    }

    await tx.update(schema.voucher).set({
      redemptionCount: sql`${schema.voucher.redemptionCount} - 1`,
      ...(isGiftCard ? { giftBalance: restoredBalance } : {}),
      updatedAt: new Date(),
    }).where(eq(schema.voucher.id, original.voucherId));

    const [row] = await tx.insert(schema.redemption).values({
      voucherId: original.voucherId,
      customerId: original.customerId,
      orderId: original.orderId,
      externalOrderId: original.externalOrderId,
      result: "ROLLBACK",
      amount: original.amount,
      parentRedemptionId: original.id,
    }).returning({ id: schema.redemption.id });
    if (!row) throw new Error("rollback insert failed");

    if (isGiftCard && restoredBalance != null) {
      await tx.insert(schema.giftCardTransaction).values({
        voucherId: original.voucherId,
        redemptionId: row.id,
        delta: amount,
        balanceAfter: restoredBalance,
        reason: "ROLLBACK",
      });
    }

    await emitEvent(tx, {
      type: "voucher.redeemed.rolled_back",
      entityId: original.voucherId,
      payload: {
        rollbackRedemptionId: row.id,
        originalRedemptionId: original.id,
        voucherId: original.voucherId,
        amount,
      },
    });

    return { ok: true, redemptionId: row.id, amount, breakdown: [],
      finalOrder: { amount: 0, currency: responseCurrency } };
  });
}
