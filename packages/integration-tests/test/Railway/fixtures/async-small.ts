/**
 * Async canvas Function whose bundle fits the start command. Its twin
 * under the same logical id is the Effect-native `ping.ts`, which is
 * uploaded, so switching between them crosses the two deploy modes.
 */
export default {
  async fetch(): Promise<Response> {
    return new Response("small");
  },
};
