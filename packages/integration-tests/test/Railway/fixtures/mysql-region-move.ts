/**
 * Async canvas Function for the MySQL in-place region move. It reaches MySQL
 * over Railway's private network (`DATABASE_URL`) with Bun's own SQL client,
 * so the test can write a marker before the move and read it back after.
 *
 * - `/write?marker=<text>` creates the table if needed and inserts the marker.
 * - `/read` returns every marker.
 */
export default {
  async fetch(request: Request, env: { DATABASE_URL: string }): Promise<Response> {
    const url = new URL(request.url);
    let sql: Bun.SQL | undefined;
    try {
      // MySQL 9 authenticates with caching_sha2_password, which asks for the
      // server's RSA key on a plain connection. The private network is
      // Railway's own, so the key exchange is allowed here.
      sql = new Bun.SQL(env.DATABASE_URL, { allowPublicKeyRetrieval: true });
      await sql`create table if not exists region_move_markers (marker varchar(64) primary key)`;
      if (url.pathname === "/write") {
        const marker = url.searchParams.get("marker") ?? "";
        await sql`insert ignore into region_move_markers (marker) values (${marker})`;
      }
      const rows: Array<{ marker: string }> =
        await sql`select marker from region_move_markers order by marker`;
      return Response.json({ markers: rows.map((row) => row.marker) });
    } catch (error) {
      return Response.json({ error: String(error) }, { status: 500 });
    } finally {
      await sql?.close().catch(() => undefined);
    }
  },
};
