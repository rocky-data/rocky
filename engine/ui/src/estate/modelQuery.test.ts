import { describe, expect, it } from "vitest";
import { modelQueryFor } from "./modelQuery";

describe("modelQueryFor", () => {
  it("leaves an address that already names the model", () => {
    expect(modelQueryFor("?model=a", "a")).toBeNull();
    expect(modelQueryFor("", null)).toBeNull();
  });

  it("names a changed model, encoded, and keeps other parameters", () => {
    expect(modelQueryFor("?model=a&x=1", "b c")).toBe("?model=b%20c&x=1");
  });

  it("drops the model when it is closed", () => {
    expect(modelQueryFor("?model=a", null)).toBe("");
    expect(modelQueryFor("?x=1&model=a", null)).toBe("?x=1");
  });
});
