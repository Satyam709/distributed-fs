import { describe, expect, it } from "vitest";
import { ago, bytes } from "./format";

describe("format", () => {
  it("bytes formats", () => {
    expect(bytes(0)).toBe("0 B");
    expect(bytes(512)).toBe("512 B");
    expect(bytes(1023)).toBe("1023 B");
    expect(bytes(1024)).toBe("1.0 KiB");
    expect(bytes(1536)).toBe("1.5 KiB");
    expect(bytes(5 * 1024 * 1024)).toBe("5.0 MiB");
    expect(bytes(1.25 * 1024 ** 3)).toBe("1.3 GiB");
    expect(bytes(3 * 1024 ** 4)).toBe("3.0 TiB");
  });

  it("ago formats", () => {
    const now = 1_000_000_000;
    expect(ago(now, now)).toBe("just now");
    expect(ago(now - 4_999, now)).toBe("just now");
    expect(ago(now - 5_000, now)).toBe("5s ago");
    expect(ago(now - 12_000, now)).toBe("12s ago");
    expect(ago(now - 59_999, now)).toBe("59s ago");
    expect(ago(now - 3 * 60_000, now)).toBe("3m ago");
    expect(ago(now - 59 * 60_000 - 59_000, now)).toBe("59m ago");
    expect(ago(now - 2 * 3_600_000, now)).toBe("2h ago");
    expect(ago(now - 50 * 3_600_000, now)).toBe("50h ago");
    // A timestamp slightly ahead of this clock (skew) is not "-3s ago".
    expect(ago(now + 3_000, now)).toBe("just now");
  });

  it("ago never for zero", () => {
    expect(ago(0, 1_000_000_000)).toBe("never");
  });
});
