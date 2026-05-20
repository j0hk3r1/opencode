import { afterEach, describe, expect } from "bun:test"
import { Effect } from "effect"
import * as Log from "@opencode-ai/core/util/log"
import { Bus } from "../../src/bus"
import { Event as ServerEvent } from "../../src/server/event"
import { Server } from "../../src/server/server"
import { EventPaths } from "../../src/server/routes/instance/httpapi/groups/event"
import { resetDatabase } from "../fixture/db"
import { disposeAllInstances, TestInstance } from "../fixture/fixture"
import { inApp } from "../lib/app-runtime"
import { it } from "../lib/effect"
import { openInstanceEventStream, readNextEvent } from "../lib/sse"

void Log.init({ print: false })

afterEach(async () => {
  await disposeAllInstances()
  await resetDatabase()
})

const publishConnected = inApp(Bus.Service.use((svc) => svc.publish(ServerEvent.Connected, {})))

const readStatusWithin = (reader: ReadableStreamDefaultReader<Uint8Array>, duration: `${number} millis`) =>
  Effect.promise(() => reader.read()).pipe(
    Effect.map((result) => (result.done ? ("closed" as const) : ("event" as const))),
    Effect.timeoutOrElse({ duration, orElse: () => Effect.succeed("open" as const) }),
  )

describe("event HttpApi", () => {
  it.instance(
    "serves event stream",
    () =>
      Effect.gen(function* () {
        const { directory } = yield* TestInstance
        const response = yield* Effect.promise(async () =>
          Server.Default().app.request(EventPaths.event, { headers: { "x-opencode-directory": directory } }),
        )

        expect(response.status).toBe(200)
        expect(response.headers.get("content-type")).toContain("text/event-stream")
        expect(response.headers.get("cache-control")).toBe("no-cache, no-transform")
        expect(response.headers.get("x-accel-buffering")).toBe("no")
        expect(response.headers.get("x-content-type-options")).toBe("nosniff")

        // Read the first event from the body, cancelling the reader before returning.
        if (!response.body) return yield* Effect.die("missing SSE response body")
        const reader = response.body.getReader()
        yield* Effect.addFinalizer(() => Effect.promise(() => reader.cancel().catch(() => undefined)))
        expect(yield* readNextEvent(reader)).toMatchObject({ type: "server.connected", properties: {} })
      }),
    { git: true, config: { formatter: false, lsp: false } },
  )

  it.instance(
    "keeps the event stream open after the initial event",
    () =>
      Effect.gen(function* () {
        const { directory } = yield* TestInstance
        const reader = yield* openInstanceEventStream(directory)
        expect(yield* readNextEvent(reader)).toMatchObject({ type: "server.connected", properties: {} })
        expect(yield* readStatusWithin(reader, "250 millis")).toBe("open")
      }),
    { git: true, config: { formatter: false, lsp: false } },
  )

  it.instance(
    "delivers instance bus events after the initial event",
    () =>
      Effect.gen(function* () {
        const { directory } = yield* TestInstance
        const reader = yield* openInstanceEventStream(directory)
        expect(yield* readNextEvent(reader)).toMatchObject({ type: "server.connected", properties: {} })

        yield* publishConnected
        expect(yield* readNextEvent(reader)).toMatchObject({ type: "server.connected", properties: {} })
      }),
    { git: true, config: { formatter: false, lsp: false } },
  )
})
