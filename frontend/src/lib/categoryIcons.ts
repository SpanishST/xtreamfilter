import {
  Baby,
  Bookmark,
  CircleCheck,
  CirclePlay,
  Clock,
  Film,
  Flame,
  Folder,
  Gamepad2,
  Heart,
  List,
  Music,
  Newspaper,
  Star,
  Tag,
  Trophy,
  Tv,
  type LucideIcon,
} from "lucide-react";

/** Every icon key the backend may already have stored on a category. */
const ICONS: Record<string, { icon: LucideIcon; label: string }> = {
  folder: { icon: Folder, label: "Folder" },
  heart: { icon: Heart, label: "Heart" },
  star: { icon: Star, label: "Star" },
  fire: { icon: Flame, label: "Flame" },
  clock: { icon: Clock, label: "Clock" },
  film: { icon: Film, label: "Film" },
  tv: { icon: Tv, label: "Television" },
  music: { icon: Music, label: "Music" },
  sports: { icon: Trophy, label: "Trophy" },
  news: { icon: Newspaper, label: "Newspaper" },
  kids: { icon: Baby, label: "Child" },
  bookmark: { icon: Bookmark, label: "Bookmark" },
  tag: { icon: Tag, label: "Tag" },
  check: { icon: CircleCheck, label: "Tick" },
  play: { icon: CirclePlay, label: "Play" },
  list: { icon: List, label: "List" },
  game: { icon: Gamepad2, label: "Game" },
};

/** The short set offered in the editor. */
export const PICKABLE_ICONS = ["folder", "heart", "star", "film", "tv", "clock", "kids", "sports", "music"];

export function categoryIcon(key?: string | null): { icon: LucideIcon; label: string } {
  return ICONS[key ?? "folder"] ?? ICONS.folder;
}
