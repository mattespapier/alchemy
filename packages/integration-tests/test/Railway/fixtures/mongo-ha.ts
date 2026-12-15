/**
 * The slice of the `mongodb` driver this Function uses. The driver is not a
 * dependency of this package: the Function installs it on Railway
 * (`build.install`), so it is loaded by name and typed here.
 */
interface ProbeCollection {
  updateOne(
    filter: { _id: string },
    update: { $set: { value: string } },
    options: { upsert: boolean; writeConcern: { w: "majority" } },
  ): Promise<unknown>;
  findOne(filter: { _id: string }): Promise<{ value?: string } | null>;
  find(filter: Record<string, unknown>): {
    toArray(): Promise<Array<{ _id: unknown; value?: unknown }>>;
  };
}
interface MongoClient {
  connect(): Promise<unknown>;
  db(name: string): {
    collection(name: string): ProbeCollection;
    command(command: Record<string, unknown>): Promise<Record<string, unknown>>;
  };
  close(): Promise<void>;
}
type MongoDriver = {
  MongoClient: new (url: string, options: { serverSelectionTimeoutMS: number }) => MongoClient;
};
const loadDriver = (): Promise<MongoDriver> => import("mongodb" as string);

/**
 * Async canvas Function for the Mongo HA cases. It connects over Railway's
 * private network with the URI Alchemy returns (`MONGO_URL`) and answers:
 *
 * - `/hello`: the replica set name and whether the node it reached is the
 *   primary (`setName` is absent on a standalone Mongo).
 * - `/rs-status`: replica set health summary (`503` until 1 primary + 2
 *   healthy secondaries are up).
 * - `/write?value=…` (optional `&id=…`, defaults to `"probe"`): upserts one
 *   probe document.
 * - `/read`: the `"probe"` (or `?id=…`) document's value, or `{ rows }` when
 *   `?rows=1` is passed.
 *
 * Never returns the connection string.
 */
export default {
  async fetch(request: Request, env: { MONGO_URL: string }): Promise<Response> {
    const url = new URL(request.url);
    const { MongoClient } = await loadDriver();
    const client = new MongoClient(env.MONGO_URL, { serverSelectionTimeoutMS: 8000 });
    try {
      await client.connect();
      const probes = client.db("alchemy").collection("probe");
      if (url.pathname === "/hello") {
        const hello = await client.db("admin").command({ hello: 1 });
        return Response.json({ setName: hello.setName ?? null, primary: hello.isWritablePrimary });
      }
      if (url.pathname === "/rs-status") {
        const status = await client.db("admin").command({ replSetGetStatus: 1 });
        const raw = Array.isArray(status.members)
          ? (status.members as Array<{ stateStr?: unknown; health?: unknown }>)
          : [];
        const members = raw.map((member) => ({
          stateStr: member.stateStr,
          health: member.health,
        }));
        const primaries = members.filter((member) => member.stateStr === "PRIMARY").length;
        const secondaries = members.filter((member) => member.stateStr === "SECONDARY").length;
        const healthy = members.every((member) => member.health === 1);
        if (members.length !== 3 || primaries !== 1 || secondaries !== 2 || !healthy) {
          return Response.json({ set: status.set ?? null, members }, { status: 503 });
        }
        return Response.json({
          set: status.set ?? null,
          primaries,
          secondaries,
          total: members.length,
        });
      }
      if (url.pathname === "/write") {
        const id = url.searchParams.get("id") ?? "probe";
        const value = url.searchParams.get("value") ?? "";
        await probes.updateOne(
          { _id: id },
          { $set: { value } },
          { upsert: true, writeConcern: { w: "majority" } },
        );
        return Response.json({ ok: true });
      }
      if (url.pathname === "/read") {
        if (url.searchParams.has("rows")) {
          const docs = await probes.find({}).toArray();
          const rows = docs
            .map((doc) => ({ id: String(doc._id), value: String(doc.value ?? "") }))
            .sort((a, b) => a.id.localeCompare(b.id));
          return Response.json({ rows });
        }
        const id = url.searchParams.get("id") ?? "probe";
        const doc = await probes.findOne({ _id: id });
        return Response.json({ value: doc?.value ?? null });
      }
      return Response.json({ error: "not found" }, { status: 404 });
    } catch (error) {
      return Response.json({ error: String(error) }, { status: 500 });
    } finally {
      await client.close().catch(() => undefined);
    }
  },
};
