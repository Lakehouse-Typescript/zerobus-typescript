import type { RestCatalog } from 'iceberg-typescript/rest';
import {
  Zerobus,
  ZerobusClient,
  ZerobusGrpcClient,
  type Receipt,
  type RecoveryStatus,
  type CheckpointInspection,
  type TargetInspection,
} from 'zerobus-typescript';
export async function writes(checkpoint: string, catalog: RestCatalog, path: string, token: string) {
  const bus = await Zerobus.open({
    checkpoint,
    targets: {
      events: { format: 'delta', path },
      archive: { format: 'iceberg', catalog, table: { namespace: ['sales'], name: 'archive' } },
    },
  });
  const { url, grpcAddress } = await bus.listen({ token, grpcPort: 0 });
  const http = new ZerobusClient({ url, token });
  const grpc = new ZerobusGrpcClient({ address: grpcAddress!, token });
  const rows = [{ id: 1n }] as const;
  const options = { idempotencyKey: '1' };
  const receipt: Receipt<'events'> = await http.ingest('events', rows, options);
  const lookup: Promise<Receipt<'events'> | undefined> = bus.getReceipt('events', options.idempotencyKey);
  await lookup;
  // @ts-expect-error The checkpoint is configured for events and archive.
  await bus.getReceipt('event', options.idempotencyKey);
  // @ts-expect-error Writes use the target names supplied when opening the bus.
  await bus.ingest('other', rows, options);
  const archive: Receipt<'archive'> = await grpc.ingest('archive', rows, options);
  // @ts-expect-error A receipt always identifies the target supplied by the caller.
  const wrong: Receipt<'events'> = archive;
  void wrong;
  grpc.close();
  // @ts-expect-error Every request needs an idempotency key for replay.
  await bus.ingest('events', rows);
  // @ts-expect-error Each new target takes a known table format.
  await Zerobus.open({ checkpoint, targets: { events: { format: 'other', path } } });
  await bus.close();
  return receipt;
}

export async function inspect(checkpoint: string, path: string) {
  const report: CheckpointInspection = await Zerobus.inspect({
    checkpoint,
    targets: { orders: { format: 'delta', path } },
  });
  const orders: TargetInspection = report.targets[0]!;
  const status: RecoveryStatus = orders.status;
  return { status, sequence: orders.confirmed?.sequence, action: orders.action };
}
