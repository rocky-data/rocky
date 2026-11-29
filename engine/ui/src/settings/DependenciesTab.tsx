import type { PackageListEntry, PackageListOutput } from "@rocky-types/package_list";
import { apiGet } from "../api";
import { CommandBlock } from "../CommandBlock";
import { Missing } from "../components";
import { DATA_TABLE, StatusSentence, plural } from "../data/shared";
import { useResource } from "../estate/useResource";
import { Loading, Pill, SettingsNotRead } from "./shared";

export type PackagesLoader = () => Promise<PackageListOutput>;

export const defaultPackagesLoader: PackagesLoader = () => apiGet<PackageListOutput>("packages");

function differs(pkg: PackageListEntry): boolean {
  return pkg.files_modified.length + pkg.files_missing.length + pkg.files_incoming.length > 0;
}

/** `GET /api/v1/packages`: the vendored packages and how their files compare with the lockfile. */
export function DependenciesTab({ load = defaultPackagesLoader }: { load?: PackagesLoader }) {
  const packages = useResource(load, []);
  if (packages.kind === "loading") return <Loading what="the package list" />;
  if (packages.kind !== "ready") return <SettingsNotRead resource={packages} what="the package list" command="rocky package list" />;
  const { lockfile, packages: entries } = packages.value;
  const drifted = entries.filter(differs).length;
  return (
    <div className="space-y-5">
      {entries.length === 0 ? (
        <StatusSentence tone="none">
          No vendored packages are recorded in <code>{lockfile}</code>.
        </StatusSentence>
      ) : drifted > 0 ? (
        <StatusSentence tone="warn">
          {drifted} of {plural(entries.length, "package", "packages")} {drifted === 1 ? "has" : "have"} files that
          differ from <code>{lockfile}</code>.
        </StatusSentence>
      ) : (
        <StatusSentence tone="ok">
          Every file of {plural(entries.length, "package", "packages")} matches <code>{lockfile}</code>.
        </StatusSentence>
      )}
      {entries.length > 0 && (
        <div className={DATA_TABLE.scroller} tabIndex={0}>
          <table aria-label="Packages" className={DATA_TABLE.table}>
            <thead className={DATA_TABLE.head}>
              <tr>
                {["Package", "Version", "Wanted", "Models", "Files"].map((head) => (
                  <th key={head} scope="col" className={DATA_TABLE.th}>
                    {head}
                  </th>
                ))}
              </tr>
            </thead>
            <tbody>
              {entries.map((pkg) => (
                <tr key={pkg.name} className={DATA_TABLE.row}>
                  <td className={`${DATA_TABLE.td} font-mono text-xs`}>{pkg.name}</td>
                  <td className={`${DATA_TABLE.td} font-mono text-xs`}>{pkg.version}</td>
                  <td className={`${DATA_TABLE.td} font-mono text-xs`}>
                    {pkg.version_spec || <Missing reason="No version range recorded" />}
                  </td>
                  <td className={`${DATA_TABLE.td} tabular-nums`}>{pkg.models.length}</td>
                  <td className={DATA_TABLE.td}>
                    <PackageFiles pkg={pkg} />
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      <div className="max-w-xl space-y-1">
        <p className="text-xs text-muted">In a terminal:</p>
        <CommandBlock command="rocky package list" />
        <CommandBlock command={entries.length > 0 ? "rocky package update" : "rocky package add <namespace>/<name>"} />
      </div>
    </div>
  );
}

function PackageFiles({ pkg }: { pkg: PackageListEntry }) {
  if (!differs(pkg)) return <Pill tone="ok">match the lockfile</Pill>;
  const groups = [
    { files: pkg.files_modified, words: ["file changed locally", "files changed locally"] },
    { files: pkg.files_missing, words: ["file missing", "files missing"] },
    { files: pkg.files_incoming, words: ["new upstream file waiting", "new upstream files waiting"] },
  ].filter((group) => group.files.length > 0);
  return (
    <div className="space-y-2">
      {groups.map(({ files, words }) => (
        <details key={words[0]}>
          <summary className="cursor-pointer">
            <Pill tone="warn">{plural(files.length, words[0] as string, words[1] as string)}</Pill>
          </summary>
          <ul className="mt-1 font-mono text-xs text-muted">
            {files.map((file) => (
              <li key={file}>{file}</li>
            ))}
          </ul>
        </details>
      ))}
    </div>
  );
}
