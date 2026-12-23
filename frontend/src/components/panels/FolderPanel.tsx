import { useState, type FormEvent } from "react";
import { ChevronRight, Folder } from "lucide-react";
import { toast } from "sonner";

import { ApiError } from "@/api/client";
import { useCreateDownloadFolder, useDownloadFolders, useDownloadPath } from "@/api/hooks/options";
import { Field } from "@/components/common/fields";
import { Panel } from "@/components/common/Panel";
import { Loading, Problem } from "@/components/common/states";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { errorText } from "@/lib/format";

/** Pick a subfolder of the download folder. Paths are relative to it. */
export function FolderPanel({
  initialPath,
  title = "Choose a folder",
  busy = false,
  onSelect,
  onClose,
}: {
  initialPath: string;
  title?: string;
  busy?: boolean;
  onSelect: (path: string) => void;
  onClose: () => void;
}) {
  const [path, setPath] = useState(initialPath);
  const [name, setName] = useState("");
  const root = useDownloadPath();
  const listing = useDownloadFolders(path);
  const create = useCreateDownloadFolder();
  const segments = path.split("/").filter(Boolean);
  const current = segments.at(-1) ?? "Library";
  // The default folders are only created by the first download.
  const missing = listing.error instanceof ApiError && listing.error.status === 404;

  const createFolder = (event: FormEvent) => {
    event.preventDefault();
    const folder = name.trim();
    if (!folder) return;
    const target = path ? `${path}/${folder}` : folder;
    create.mutate(target, {
      onSuccess: (result) => {
        setPath(result.path || target);
        setName("");
      },
      onError: (error) => toast.error(errorText(error, "The folder could not be created.")),
    });
  };

  return (
    <Panel
      onClose={onClose}
      title={title}
      sub={`Inside your download folder${root.data ? `, ${root.data.download_path}` : ""}.`}
      footer={
        <>
          <Button variant="outline" onClick={onClose}>
            Cancel
          </Button>
          <Button
            className="max-w-full min-w-0"
            disabled={busy || listing.data?.writable === false}
            onClick={() => onSelect(path)}
          >
            <span className="truncate">Save in {current}</span>
          </Button>
        </>
      }
    >
      <div>
        <nav aria-label="Current folder" className="mb-2 -ml-2.5 flex flex-wrap items-center">
          {["Library", ...segments].map((segment, index) => {
            const last = index === segments.length;
            return (
              <span key={index} className="flex items-center">
                {index > 0 && <ChevronRight className="size-3.5 text-muted-foreground" aria-hidden />}
                <Button
                  variant="ghost"
                  size="compact"
                  aria-current={last ? "true" : undefined}
                  className={last ? "text-foreground" : undefined}
                  onClick={() => setPath(segments.slice(0, index).join("/"))}
                >
                  {segment}
                </Button>
              </span>
            );
          })}
        </nav>
        {listing.isLoading ? (
          <Loading label="Loading folders" />
        ) : missing ? (
          <p className="border-y py-4 text-muted-foreground">
            This folder does not exist yet. It is created with the first download.
          </p>
        ) : listing.isError ? (
          <Problem error={listing.error} onRetry={() => void listing.refetch()} />
        ) : listing.data?.folders.length === 0 ? (
          <p className="border-y py-4 text-muted-foreground">No folder inside {current}.</p>
        ) : (
          <ul className="border-b">
            {listing.data?.folders.map((folder) => (
              <li key={folder.path} className="border-t">
                <button
                  type="button"
                  className="flex min-h-14 w-full items-center gap-4 px-2 text-left"
                  onClick={() => setPath(folder.path)}
                >
                  <Folder className="size-5 shrink-0 text-muted-foreground" strokeWidth={1.8} aria-hidden />
                  <span className="min-w-0 flex-1 break-words">{folder.name}</span>
                  {!folder.writable && <span className="text-sm text-muted-foreground">Read only</span>}
                  <ChevronRight className="size-4 shrink-0 text-muted-foreground" aria-hidden />
                </button>
              </li>
            ))}
          </ul>
        )}
        {listing.data?.writable === false && (
          <p role="alert" className="mt-3 text-destructive">
            XtreamFilter cannot write in {current}. Choose another folder.
          </p>
        )}
      </div>
      <form onSubmit={createFolder} className="flex items-end gap-2.5">
        <Field label="New folder" className="flex-1">
          {(id) => <Input id={id} placeholder="Name" value={name} onChange={(event) => setName(event.target.value)} />}
        </Field>
        <Button type="submit" variant="outline" disabled={!name.trim() || create.isPending}>
          Create
        </Button>
      </form>
    </Panel>
  );
}
