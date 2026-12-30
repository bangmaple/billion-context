// Long chats: each save must not redo work that is O(history), and a metering
// value must not latch a session on full ingest. All data here is synthetic.
import { test } from "node:test";
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { UnifiedStore } from "../src/storage/store.ts";
import { UnifiedShadow, VERIFY_EVERY_INGESTS } from "../src/storage/shadow.ts";
import { planIngest, type LegacySessionLike } from "../src/storage/ingest.ts";
import { openSqliteDatabase } from "../src/storage/driver.ts";
import { requestModelFromBody } from "../src/upstream-throttle.ts";
import type { CoreMessage } from "acp-kernel";

process.env.BILI_PERSIST_ZSTD = "0";
const dir = fs.mkdtempSync(path.join(os.tmpdir(), "bili-long-chats-"));
process.env.BILI_CONFIG_FILE = path.join(dir, "no-config.json");
process.env.BILI_STORAGE_UNIFIED = "legacy";

const png = "data:image/png;base64," + Buffer.alloc(3000, 7).toString("base64");

function messages(n: number, thinking: number): CoreMessage[] {
    return Array.from({ length: n }, (_, i) => ({
        id: `h_${i}`,
        role: i % 2 === 0 ? "user" : "assistant",
        contentType: i % 2 === 0 ? "text" : "reasoning",
        text: `synthetic ${i}`,
        ...(i % 2 === 1 ? { thinkingSignature: "sig", thinkingTokens: thinking } : {}),
        ...(i === 2 ? { rawItem: { url: png } } : {}),
    }) as CoreMessage);
}

function session(id: string, lastMessages: CoreMessage[]): LegacySessionLike {
    return {
        id,
        createdAt: 1_000,
        lastSeen: 2_000,
        meta: { protocol: "anthropic" },
        stats: { requests: 1 },
        metadata: {},
        state: { blocks: [], messageRefs: { byRaw: {}, byRef: {} }, nextBlockId: 1, nextRunId: 1 },
        blockContents: new Map(),
        lastMessages,
        lastMessagesFolded: false,
    };
}

test("a re-projected thinkingTokens value is not digest drift", () => {
    const sdir = fs.mkdtempSync(path.join(dir, "drift-"));
    const shadow = UnifiedShadow.maybeOpen(sdir, { BILI_STORAGE_UNIFIED: "shadow" }, (r) => r as LegacySessionLike)!;
    try {
        for (let save = 0; save <= VERIFY_EVERY_INGESTS; save++) {
            // Odd length: the list ends on a user message, as a real request does.
            shadow.record(session("s1", messages(5 + save * 2, 100 + save)));
        }
        assert.equal(shadow.stats.verifySamples, 2);
        assert.equal(shadow.stats.verifyDrift, 0);
        assert.equal(shadow.stats.deltaIngests, VERIFY_EVERY_INGESTS);
    } finally {
        shadow.close();
    }
});

test("a repeated full ingest leaves refcounts and media rows as they were", () => {
    const db = path.join(dir, "refs.db");
    const store = UnifiedStore.open(db);
    const dump = () => {
        const h = openSqliteDatabase(db).db;
        try {
            return JSON.stringify([
                h.prepare("SELECT hash, refcount FROM content ORDER BY hash").all(),
                h.prepare("SELECT seq, content_hash, identity, retired_at FROM messages ORDER BY seq").all(),
                h.prepare("SELECT seq, media_hash FROM message_media ORDER BY seq, media_hash").all(),
            ]);
        } finally {
            h.close();
        }
    };
    try {
        const s = session("s2", messages(6, 5));
        assert.equal(store.ingestSession(planIngest(s), undefined, { completeLog: true }), true);
        const first = dump();
        assert.equal(store.ingestSession(planIngest(s), undefined, { completeLog: true }), true);
        assert.equal(dump(), first);
        assert.match(first, /"media_hash"/);
    } finally {
        store.close();
    }
});

test("block views are serialized again when the view object changes", () => {
    const s = session("s3", messages(2, 1));
    s.state.blocks = [{ blockId: "b1", summary: "sum", effectiveMessageIds: ["h_0"], directMessageIds: ["h_0"], tier: 1, active: true, createdAt: 1 } as never];
    const view = { text: "original", count: 1 };
    s.blockContents = new Map([["b1", { one: null, full: view }]]);
    const before = planIngest(s).blocks[0]!;
    assert.equal(planIngest(s).blocks[0]!.summaryHash, before.summaryHash);
    view.text = "edited";
    const after = planIngest(s).blocks[0]!;
    assert.equal(after.summary, JSON.stringify(view));
    assert.notEqual(after.summaryHash, before.summaryHash);
});

test("the model scan reads bytes and text alike", () => {
    const bodies = [
        { messages: [{ text: "plain \"quoted\" \\ \u00e9 \u4e2d\n".repeat(50) }], model: "m-1" },
        { model: "m-2", x: "" },
    ].map((b) => JSON.stringify(b));
    bodies.push('{"a":"unterminated', '{"a":"ctl\u0001","model":"no"}', '{"a":"bad\\q","model":"no"}');
    for (const text of bodies) {
        assert.equal(requestModelFromBody(Buffer.from(text)), requestModelFromBody(text), text);
    }
    assert.equal(requestModelFromBody(Buffer.from(bodies[0]!)), "m-1");
});
