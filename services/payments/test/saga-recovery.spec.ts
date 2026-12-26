import { Logger } from '@nestjs/common';
import { PaymentSaga } from '../src/payment.saga';

Logger.overrideLogger(false); // keep test output clean

/**
 * Unit tests for the saga recovery job (no infrastructure): a slow PSP must not let recovery passes
 * overlap, and a batch must be worked with bounded parallelism instead of one payment at a time.
 */
describe('PaymentSaga recovery', () => {
  const ids = Array.from({ length: 20 }, (_, i) => `00000000-0000-4000-8000-${String(i).padStart(12, '0')}`);

  function build(pspDelayMs: number) {
    let inFlight = 0;
    let maxInFlight = 0;
    let payouts = 0;
    const client = {
      query: jest.fn(async (sql: string) => (sql.trim().startsWith('SELECT id FROM payments') ? { rows: ids.map((id) => ({ id })) } : { rows: [] })),
      release: jest.fn(),
    };
    const pool: any = { connect: async () => client, query: jest.fn(async () => ({ rows: [] })) };
    const payments: any = {
      find: async (id: string) => ({
        id,
        status: 'FUNDS_HELD',
        createdAt: new Date().toISOString(),
        pspAttempts: 0,
        amount: 100,
        currency: 'INR',
        payeeAccountId: 'payee',
        payerAccountId: 'payer',
      }),
      transition: async () => undefined,
    };
    const psp: any = {
      payout: async () => {
        payouts++;
        inFlight++;
        maxInFlight = Math.max(maxInFlight, inFlight);
        await new Promise((r) => setTimeout(r, pspDelayMs));
        inFlight--;
        return { pspReference: 'po_1', status: 'succeeded' };
      },
    };
    const saga = new PaymentSaga(payments, psp, pool, {} as any, {} as any);
    return { saga, stats: () => ({ maxInFlight, payouts }) };
  }

  it('works a batch with bounded parallelism (default 8)', async () => {
    const { saga, stats } = build(30);
    const started = Date.now();
    expect(await saga.recoverStuckPayments()).toBe(20);
    expect(stats().payouts).toBe(20);
    expect(stats().maxInFlight).toBe(8);
    expect(Date.now() - started).toBeLessThan(20 * 30); // faster than serial
  });

  it('never runs two passes at the same time', async () => {
    const { saga, stats } = build(50);
    const first = saga.recoverStuckPayments();
    expect(await saga.recoverStuckPayments()).toBe(0); // skipped: previous pass still running
    expect(await first).toBe(20);
    expect(stats().payouts).toBe(20);
    expect(await saga.recoverStuckPayments()).toBe(20); // guard released afterwards
  });
});
