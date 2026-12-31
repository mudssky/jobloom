import {
  AlertTriangle,
  ArrowRight,
  ArrowUpRight,
  Check,
  ChevronDown,
  ChevronRight,
  Clock,
  Copy,
  Database,
  Eye,
  Grid2x2,
  History,
  Inbox,
  Info,
  Languages,
  Layers,
  List,
  Menu,
  Monitor,
  Moon,
  Network,
  PanelLeft,
  Pause,
  Play,
  RefreshCw,
  RotateCcw,
  Search,
  Server,
  Shield,
  SlidersHorizontal,
  Square,
  Sun,
  X,
} from 'lucide-react'

const glyphs = {
  grid: Grid2x2,
  layers: Layers,
  clock: Clock,
  list: List,
  inbox: Inbox,
  search: Search,
  network: Network,
  server: Server,
  db: Database,
  shield: Shield,
  chevron: ChevronDown,
  right: ChevronRight,
  arrow: ArrowRight,
  launch: ArrowUpRight,
  refresh: RefreshCw,
  menu: Menu,
  alert: AlertTriangle,
  info: Info,
  check: Check,
  x: X,
  sliders: SlidersHorizontal,
  eye: Eye,
  play: Play,
  pause: Pause,
  copy: Copy,
  retry: RotateCcw,
  history: History,
  stop: Square,
  sun: Sun,
  moon: Moon,
  system: Monitor,
  panel: PanelLeft,
  languages: Languages,
}

export type IconName = keyof typeof glyphs

export function Icon({ name, size = 17 }: { name: IconName; size?: number }) {
  const Glyph = glyphs[name]
  return <Glyph aria-hidden="true" className="icon" size={size} strokeWidth={1.8} />
}

export function Mark() {
  return (
    <svg
      className="weave"
      viewBox="0 0 32 32"
      fill="none"
      strokeWidth="4.4"
      strokeLinecap="round"
      aria-hidden="true"
    >
      <path stroke="currentColor" d="M11 4v17a6 6 0 0 1-6 6H4m17-23v17a6 6 0 0 0 6 6h1" />
      <path stroke="var(--accent)" d="M4 10h12m10 0h2M4 18h2m10 0h12" />
    </svg>
  )
}
