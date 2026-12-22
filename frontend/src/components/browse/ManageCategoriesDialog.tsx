import { useState } from "react";
import { toast } from "sonner";
import { Pencil, Plus, Trash2 } from "lucide-react";

import type { BrowseCategory } from "@/api/types";
import { useDeleteCategory } from "@/api/hooks/browse";
import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogContent,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";

import { ConfirmDialog } from "@/components/common/ConfirmDialog";
import { categoryIconGlyph } from "./types";

interface ManageCategoriesDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  categories: BrowseCategory[];
  onEdit: (categoryId: string) => void;
  onCreate: () => void;
}

export function ManageCategoriesDialog({
  open,
  onOpenChange,
  categories,
  onEdit,
  onCreate,
}: ManageCategoriesDialogProps) {
  const [deleteTarget, setDeleteTarget] = useState<BrowseCategory | null>(null);
  const deleteCategory = useDeleteCategory();

  const confirmDelete = async () => {
    if (!deleteTarget) return;
    const id = deleteTarget.id;
    try {
      await deleteCategory.mutateAsync(id);
      toast.info(`Deleted "${deleteTarget.name}"`);
      setDeleteTarget(null);
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "Failed to delete category");
    }
  };

  return (
    <>
      <Dialog open={open} onOpenChange={onOpenChange}>
        <DialogContent className="sm:max-w-lg">
          <DialogHeader>
            <DialogTitle>Manage Categories</DialogTitle>
          </DialogHeader>

          <div className="max-h-[50vh] space-y-2 overflow-y-auto">
            {categories.length === 0 && (
              <p className="py-4 text-center text-sm text-muted-foreground">No categories yet</p>
            )}
            {categories.map((cat) => (
              <div
                key={cat.id}
                className="flex items-center gap-3 rounded-md border border-muted/60 p-2"
              >
                <span className="text-xl" aria-hidden>
                  {categoryIconGlyph(cat.icon)}
                </span>
                <div className="min-w-0 flex-1">
                  <div className="truncate text-sm font-medium">{cat.name}</div>
                  <div className="text-xs text-muted-foreground">
                    {cat.mode} — {cat.item_count ?? 0} items
                  </div>
                </div>
                <Button
                  type="button"
                  variant="secondary"
                  size="sm"
                  onClick={() => {
                    onOpenChange(false);
                    onEdit(cat.id);
                  }}
                >
                  <Pencil className="size-3.5" aria-hidden /> Edit
                </Button>
                <Button
                  type="button"
                  variant="destructive"
                  size="sm"
                  onClick={() => setDeleteTarget(cat)}
                >
                  <Trash2 className="size-3.5" aria-hidden /> Delete
                </Button>
              </div>
            ))}
          </div>

          <DialogFooter>
            <Button
              type="button"
              className="w-full"
              onClick={() => {
                onOpenChange(false);
                onCreate();
              }}
            >
              <Plus className="size-4" aria-hidden /> Create New Category
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      <ConfirmDialog
        open={deleteTarget !== null}
        onOpenChange={(open) => {
          if (!open) setDeleteTarget(null);
        }}
        title="Delete category?"
        description={
          deleteTarget
            ? `"${deleteTarget.name}" and its item list will be removed. This cannot be undone.`
            : undefined
        }
        confirmLabel="Delete"
        destructive
        onConfirm={() => void confirmDelete()}
      />
    </>
  );
}
