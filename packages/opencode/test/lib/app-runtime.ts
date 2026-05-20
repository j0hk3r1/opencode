import { Effect } from "effect"
import { type AppServices, AppRuntime } from "../../src/effect/app-runtime"
import { InstanceRef } from "../../src/effect/instance-ref"

/**
 * Runs an Effect inside the global AppRuntime, forwarding the test scope's
 * InstanceRef so AppRuntime services (Bus, Sync, etc.) resolve against the
 * same instance the test was scoped to.
 *
 * Pair with `it.instance` — that fixture provides InstanceRef. Without it,
 * this helper will die.
 */
export const inApp = <A, E>(eff: Effect.Effect<A, E, AppServices>) =>
  Effect.flatMap(InstanceRef, (ctx) =>
    ctx
      ? Effect.promise(() => AppRuntime.runPromise(eff.pipe(Effect.provideService(InstanceRef, ctx))))
      : Effect.die("InstanceRef not provided in test scope; use it.instance"),
  )
