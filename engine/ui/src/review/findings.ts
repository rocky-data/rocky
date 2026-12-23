function recordedType(value: unknown): string | null {
  if (value === undefined || value === null || value === "?") return null;
  return String(value);
}

/** One breaking finding as a sentence, from the tagged union the engine emits. */
export function describeFinding(finding: { change: unknown }): string {
  const change = finding.change as Record<string, unknown>;
  const kind = String(change.kind ?? "unknown");
  const model = String(change.model ?? "?");
  const column = change.column === undefined ? null : String(change.column);
  switch (kind) {
    case "model_removed":
      return `${model} is removed`;
    case "model_added":
      return `${model} is added`;
    case "column_dropped": {
      const dataType = recordedType(change.data_type);
      return dataType === null
        ? `${model}.${column} is dropped (type not recorded)`
        : `${model}.${column} is dropped (was ${dataType})`;
    }
    case "column_added":
      return `${model}.${column} is added (${recordedType(change.data_type) ?? "type not recorded"}${
        change.nullable === false ? ", not null" : ""
      })`;
    case "column_type_changed":
      return `${model}.${column} changes type, ${recordedType(change.old_type) ?? "type not recorded"} to ${
        recordedType(change.new_type) ?? "type not recorded"
      }${change.narrowing === true ? " (narrowing)" : ""}`;
    case "column_nullability_changed":
      return `${model}.${column} becomes ${change.new_nullable === true ? "nullable" : "not null"}`;
    default:
      return `${model}${column === null ? "" : `.${column}`}: ${kind.replace(/_/g, " ")}`;
  }
}
