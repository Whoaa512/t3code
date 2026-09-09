import { expect, it } from "@effect/vitest";
import { ProviderInstanceId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";

import { makePiTextGeneration } from "./PiTextGeneration.ts";

it.effect("fails Pi metadata generation honestly", () =>
  Effect.gen(function* () {
    const error = yield* Effect.flip(
      makePiTextGeneration().generateThreadTitle({
        cwd: "/tmp",
        message: "test",
        modelSelection: {
          instanceId: ProviderInstanceId.make("pi"),
          model: "anthropic/claude-sonnet",
        },
      }),
    );
    expect(error).toMatchObject({
      _tag: "TextGenerationError",
      operation: "generateThreadTitle",
    });
  }),
);
