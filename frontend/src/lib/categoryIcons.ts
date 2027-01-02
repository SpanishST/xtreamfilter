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
import { phrase, type PlainText } from "@/i18n";

/** Every icon key the backend may already have stored on a category. */
const ICONS: Record<string, { icon: LucideIcon; label: PlainText }> = {
  folder: { icon: Folder, label: phrase("Folder") },
  heart: { icon: Heart, label: phrase("Heart") },
  star: { icon: Star, label: phrase("Star") },
  fire: { icon: Flame, label: phrase("Flame") },
  clock: { icon: Clock, label: phrase("Clock") },
  film: { icon: Film, label: phrase("Film") },
  tv: { icon: Tv, label: phrase("Television") },
  music: { icon: Music, label: phrase("Music") },
  sports: { icon: Trophy, label: phrase("Trophy") },
  news: { icon: Newspaper, label: phrase("Newspaper") },
  kids: { icon: Baby, label: phrase("Child") },
  bookmark: { icon: Bookmark, label: phrase("Bookmark") },
  tag: { icon: Tag, label: phrase("Tag") },
  check: { icon: CircleCheck, label: phrase("Tick") },
  play: { icon: CirclePlay, label: phrase("Play||icon") },
  list: { icon: List, label: phrase("List") },
  game: { icon: Gamepad2, label: phrase("Game") },
};

/** The short set offered in the editor. */
export const PICKABLE_ICONS = ["folder", "heart", "star", "film", "tv", "clock", "kids", "sports", "music"];

export function categoryIcon(key?: string | null): { icon: LucideIcon; label: PlainText } {
  return ICONS[key ?? "folder"] ?? ICONS.folder;
}
