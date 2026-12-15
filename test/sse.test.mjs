import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { jitterDelay, parseSseData, parseSseFrame, withIdleDeadline } from "../scripts/lib/sse.mjs";

describe("sse", () => {
  it("parses comment frames including : connected", () => {
    const f = parseSseFrame(": connected");
    assert.equal(f.comment, true);
    assert.equal(f.event, "");
    assert.equal(f.data, "");
  });

  it("parses id, event, and multi-line data frames", () => {
    const f = parseSseFrame("id: 42\nevent: message.delivered\ndata: {\"a\":1,\ndata: \"b\":2}");
    assert.equal(f.comment, false);
    assert.equal(f.id, "42");
    assert.equal(f.event, "message.delivered");
    assert.deepEqual(parseSseData(f.data), { a: 1, b: 2 });
  });

  it("handles CRLF frames", () => {
    const f = parseSseFrame("id: 7\r\nevent: unauthorized\r\ndata: {}");
    assert.equal(f.id, "7");
    assert.equal(f.event, "unauthorized");
    assert.deepEqual(parseSseData(f.data), {});
  });

  it("returns null on malformed JSON data", () => {
    assert.equal(parseSseData("not-json"), null);
    assert.equal(parseSseData("123"), null);
  });

  it("bounds jitterDelay within +/-15%", () => {
    assert.equal(jitterDelay(1000, () => 0), 850);
    assert.equal(jitterDelay(1000, () => 0.5), 1000);
    assert.equal(jitterDelay(1000, () => 1), 1150);
  });

  it("resolves withIdleDeadline before timeout and fires onExpire on expiry", async () => {
    let expired = false;
    const ok = await withIdleDeadline(Promise.resolve("pong"), () => {
      expired = true;
    }, 200);
    assert.equal(ok, "pong");
    assert.equal(expired, false);

    let expired2 = false;
    await assert.rejects(
      () =>
        withIdleDeadline(
          new Promise(() => {}),
          () => {
            expired2 = true;
          },
          30,
        ),
      /treating link as dead/,
    );
    assert.equal(expired2, true);
  });
});
