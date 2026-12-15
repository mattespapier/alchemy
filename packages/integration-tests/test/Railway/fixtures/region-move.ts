import { Client } from "pg";

/**
 * Async canvas Function for the in-place region move. It reaches the
 * Postgres over Railway's private network (`DATABASE_URL`), so the test can
 * write a marker before the move and read it back after.
 *
 * - `/write?marker=<text>` creates the table if needed and inserts the marker.
 * - `/read` returns every marker.
 */
export default {
  async fetch(
    request: Request,
    env: { DATABASE_URL: string; DIRECT_DATABASE_URL?: string },
  ): Promise<Response> {
    const url = new URL(request.url);
    const connectionString =
      url.searchParams.get("target") === "direct" && env.DIRECT_DATABASE_URL !== undefined
        ? env.DIRECT_DATABASE_URL
        : env.DATABASE_URL;
    const client = new Client({ connectionString });
    try {
      await client.connect();
      await client.query(
        "create table if not exists region_move_markers (marker text primary key)",
      );
      if (url.pathname === "/write") {
        const marker = url.searchParams.get("marker") ?? "";
        await client.query(
          "insert into region_move_markers (marker) values ($1) on conflict (marker) do nothing",
          [marker],
        );
      }
      const result = await client.query("select marker from region_move_markers order by marker");
      return Response.json({ markers: result.rows.map((row) => row.marker) });
    } catch (error) {
      return Response.json({ error: String(error) }, { status: 500 });
    } finally {
      await client.end().catch(() => undefined);
    }
  },
};
