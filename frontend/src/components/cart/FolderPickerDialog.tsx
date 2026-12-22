import { useState } from "react";
import { toast } from "sonner";
import { Check, ChevronRight, FolderPlus, Folder as FolderIcon, Loader2 } from "lucide-react";

import {
  useCreateDownloadFolder,
  useDownloadFolders,
} from "@/api/hooks/options";
import { ApiError } from "@/api/client";
import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { Input } from "@/components/ui/input";

interface FolderPickerDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  /** Folder to open the picker at (relative to the download path). */
  initialPath: string;
  title?: string;
  onSelect: (path: string) => void;
}

/**
 * Browse download subfolders and pick one. Mirrors the legacy folder picker:
 * breadcrumb navigation, per-folder writability, inline folder creation.
 *
 * Callers should render this conditionally (only while open) so the initial
 * path is picked up from props on mount.
 */
export function FolderPickerDialog({
  open,
  onOpenChange,
  initialPath,
  title = "Choose Download Folder",
  onSelect,
}: FolderPickerDialogProps) {
  const [path, setPath] = useState<string | null>(initialPath || "");
  const [creating, setCreating] = useState(false);
  const [newName, setNewName] = useState("");

  const folders = useDownloadFolders(path);
  const createFolder = useCreateDownloadFolder();

  const select = () => {
    onSelect(path ?? "");
    onOpenChange(false);
  };

  const submitNewFolder = async () => {
    const name = newName.trim();
    if (!name || path === null) return;
    const target = path ? `${path}/${name}` : name;
    try {
      const result = await createFolder.mutateAsync(target);
      setPath(result.path || target);
      setCreating(false);
      setNewName("");
    } catch (error) {
      const message = error instanceof ApiError ? error.message : "Could not create folder";
      toast.error(message);
    }
  };

  const segments = (path ?? "").split("/").filter(Boolean);

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="sm:max-w-lg">
        <DialogHeader>
          <DialogTitle>{title}</DialogTitle>
          <DialogDescription>
            Pick a subfolder of the download path — downloads land there relative to it.
          </DialogDescription>
        </DialogHeader>

        <div className="space-y-2">
          <nav className="flex flex-wrap items-center gap-1 text-sm text-muted-foreground" aria-label="Folder path">
            <button
              type="button"
              onClick={() => setPath("")}
              className="rounded px-1.5 py-0.5 hover:bg-muted hover:text-foreground"
            >
              Library root
            </button>
            {segments.map((segment, index) => {
              const partPath = segments.slice(0, index + 1).join("/");
              return (
                <span key={partPath} className="flex items-center gap-1">
                  <ChevronRight className="size-3" aria-hidden />
                  <button
                    type="button"
                    onClick={() => setPath(partPath)}
                    className="rounded px-1.5 py-0.5 hover:bg-muted hover:text-foreground"
                  >
                    {segment}
                  </button>
                </span>
              );
            })}
          </nav>

          <div className="max-h-64 min-h-32 overflow-y-auto rounded-md border">
            {folders.isLoading && (
              <div className="flex items-center justify-center gap-2 py-10 text-sm text-muted-foreground" role="status">
                <Loader2 className="size-4 animate-spin" aria-hidden />
                Loading folders…
              </div>
            )}
            {folders.isError && (
              <p className="p-4 text-sm text-destructive">
                {folders.error instanceof ApiError
                  ? folders.error.message
                  : "Could not read folder."}
              </p>
            )}
            {folders.data && folders.data.folders.length === 0 && !creating && (
              <p className="p-4 text-center text-sm text-muted-foreground">No subfolders here</p>
            )}
            {folders.data?.folders.map((folder) => (
              <button
                key={folder.path}
                type="button"
                onClick={() => setPath(folder.path)}
                className="flex w-full items-center gap-2 border-b border-border/60 px-3 py-2 text-left text-sm transition-colors last:border-b-0 hover:bg-muted/60"
              >
                <FolderIcon className="size-4 shrink-0 text-primary/70" aria-hidden />
                <span className="min-w-0 flex-1 truncate">{folder.name}</span>
                {!folder.writable && (
                  <span className="shrink-0 text-xs text-destructive">read-only</span>
                )}
                <ChevronRight className="size-4 shrink-0 text-muted-foreground" aria-hidden />
              </button>
            ))}
            {creating && (
              <div className="flex items-center gap-2 border-t border-border/60 p-2">
                <Input
                  autoFocus
                  value={newName}
                  placeholder="New folder name"
                  onChange={(event) => setNewName(event.target.value)}
                  onKeyDown={(event) => {
                    if (event.key === "Enter") void submitNewFolder();
                  }}
                  className="h-8"
                />
                <Button size="sm" onClick={submitNewFolder} disabled={createFolder.isPending}>
                  {createFolder.isPending ? <Loader2 className="animate-spin" aria-hidden /> : null}
                  Create
                </Button>
              </div>
            )}
          </div>
        </div>

        <DialogFooter className="gap-2 sm:gap-2">
          <Button variant="outline" onClick={() => setCreating((value) => !value)}>
            <FolderPlus aria-hidden />
            New folder
          </Button>
          <Button variant="outline" onClick={() => onOpenChange(false)}>
            Cancel
          </Button>
          <Button onClick={select}>
            <Check aria-hidden />
            Select this folder
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}