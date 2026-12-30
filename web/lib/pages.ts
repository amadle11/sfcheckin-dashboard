// Every page in the app, grouped into the four sections of the sidebar.
//
// Access is per page: an admin ticks the pages each person can see (People page). Admins
// see everything. A page that is switched off on Settings › Modules is hidden from the menu
// and returns 404 for everyone, admins included, so unfinished work stays out of the way
// without deleting its code.

export type PageKey =
  // Dashboard
  | "dashboard"
  | "projects"
  // Reporting
  | "checkin"
  | "athletics"
  // Operations
  | "time-off"
  | "time-off-manage"
  // Group Fitness
  | "gf-classes"
  | "gf-schedule"
  | "gf-attendance"
  | "gf-setup"
  // Admin
  | "admin"
  | "settings"
  // Built earlier, hidden until they're the focus again
  | "members"
  | "billing"
  | "group-fitness"
  | "sources"
  | "personal-training"
  | "sales"
  | "juice-bar";

export type SectionKey = "dashboard" | "checkins" | "reporting" | "operations" | "groupfit" | "admin";

// Process sections (Operations, Group Fitness) hold only the work screens, split by the job
// people do. Check-ins has its own place in the menu. Every other report lives under Reporting,
// whatever process it comes from.
export const SECTIONS: { key: SectionKey; label: string }[] = [
  { key: "dashboard", label: "Home" },
  { key: "operations", label: "Operations" },
  { key: "groupfit", label: "Group Fitness" },
  { key: "checkins", label: "Check-ins" },
  { key: "reporting", label: "Reports" },
  { key: "admin", label: "Admin" },
];

export interface Page {
  key: PageKey;
  label: string;
  href: string;
  section: SectionKey;
  /** Shown indented under another page in the menu. */
  parent?: PageKey;
  /** Only admins, never grantable. */
  adminOnly?: boolean;
  /** Off until an admin turns it on under Settings › Modules. */
  hiddenByDefault?: boolean;
  /** Not in the menu (reached from another page). */
  noMenu?: boolean;
  /** One line on the People page so admins know what they're granting. */
  grants?: string;
}

export const PAGES: Page[] = [
  { key: "dashboard", label: "Home", href: "/", section: "dashboard", grants: "Home: what's coming" },
  { key: "projects", label: "Projects", href: "/projects", section: "dashboard", grants: "View and add initiatives", hiddenByDefault: true },

  { key: "checkin", label: "Check-ins", href: "/checkin", section: "checkins", grants: "All check-ins, ghost members, member lookup", hiddenByDefault: true },
  { key: "athletics", label: "Athletics", href: "/athletics", section: "reporting", grants: "Athletics members, check-ins, notes", hiddenByDefault: true },
  { key: "group-fitness", label: "Group Fitness", href: "/group-fitness", section: "reporting", grants: "Class attendance by week and class (from the sheet for now)", hiddenByDefault: true },

  { key: "members", label: "Members", href: "/members", section: "reporting", hiddenByDefault: true },
  { key: "billing", label: "Billing", href: "/billing", section: "reporting", hiddenByDefault: true },
  { key: "personal-training", label: "Personal Training", href: "/area/personal-training", section: "reporting", hiddenByDefault: true },
  { key: "sales", label: "Sales & Commissions", href: "/area/sales", section: "reporting", hiddenByDefault: true },
  { key: "juice-bar", label: "Juice Bar", href: "/area/juice-bar", section: "reporting", hiddenByDefault: true },

  { key: "time-off-manage", label: "Floor Staff", href: "/time-off/manage", section: "operations", grants: "Time off requests, approvals, staff" },
  { key: "time-off", label: "Floor Staff", href: "/time-off", section: "operations", grants: "Request days off and see who's off" },

  { key: "gf-classes", label: "My classes", href: "/gf", section: "groupfit", grants: "Their own classes and subs" },
  { key: "gf-schedule", label: "Schedule", href: "/gf/schedule", section: "groupfit", grants: "Weekly template, subs and cancellations for their areas" },
  { key: "gf-attendance", label: "Attendance", href: "/gf/attendance", section: "groupfit", grants: "Headcounts, class sign-in and who still has to be charged" },
  { key: "gf-setup", label: "Setup", href: "/gf/setup", section: "groupfit", adminOnly: true },

  { key: "admin", label: "People", href: "/admin", section: "admin", adminOnly: true },
  { key: "settings", label: "Settings", href: "/settings", section: "admin", adminOnly: true },
  { key: "sources", label: "Sources", href: "/sources", section: "admin", hiddenByDefault: true, adminOnly: true },
];

export const pageByKey = (key: string): Page | undefined => PAGES.find((p) => p.key === key);

/** Pages an admin can tick per person. */
export const GRANTABLE: Page[] = PAGES.filter((p) => !p.adminOnly);

/** Pages that can be switched on and off under Settings › Modules. Admin pages always stay on. */
export const TOGGLEABLE: Page[] = PAGES.filter((p) => p.key !== "admin" && p.key !== "settings");

// --------------------------------------------------------------------- roles

export type Role = "admin" | "executive" | "manager" | "coordinator" | "staff" | "instructor" | "floor";

export const ROLES: { key: Role; label: string; pages: PageKey[] | "all" }[] = [
  { key: "floor", label: "Floor staff", pages: ["time-off"] },
  { key: "instructor", label: "Instructor", pages: ["gf-classes"] },
  { key: "coordinator", label: "GF coordinator", pages: ["gf-classes", "gf-schedule", "gf-attendance", "group-fitness"] },
  { key: "staff", label: "Staff", pages: [] },
  { key: "manager", label: "Manager", pages: ["dashboard", "projects", "athletics", "time-off-manage", "time-off"] },
  { key: "executive", label: "Executive", pages: ["dashboard", "projects", "checkin", "athletics", "time-off-manage", "time-off"] },
  { key: "admin", label: "Admin", pages: "all" },
];

export const ROLE_LABEL: Record<string, string> = {
  admin: "Admin",
  executive: "Executive",
  manager: "Manager",
  coordinator: "GF coordinator",
  staff: "Staff",
  instructor: "Instructor",
  floor: "Floor staff",
};

/** Admins first, floor staff last: the order the People page lists people in. */
export const ROLE_ORDER: Role[] = ["admin", "executive", "manager", "coordinator", "staff", "instructor", "floor"];

/**
 * The role to show and edit. Before Floor staff was its own role, the people invited from the
 * Time Off roster were saved as Staff with only the staff calendar, so those read as Floor staff.
 */
export function roleOf(u: { role: string; pages?: string[] }): Role {
  if (u.role === "staff" && u.pages && u.pages.length > 0 && u.pages.every((p) => p === "time-off")) return "floor";
  return (ROLE_ORDER as string[]).includes(u.role) ? (u.role as Role) : "staff";
}

/** What's planned, shown on Home. A module that's switched on drops off. */
export const COMING_SOON: { key: PageKey | "commissions"; label: string; note: string }[] = [
  { key: "gf-schedule", label: "Group Fitness", note: "Schedule, subs, sign-in and attendance" },
  { key: "athletics", label: "Athletics", note: "Members, check-ins, new-member alerts" },
  { key: "juice-bar", label: "Juice Bar", note: "Sales and margin" },
  { key: "checkin", label: "Check-ins", note: "Daily visits and ghost members" },
  { key: "members", label: "Members", note: "Joins, cancels, retention" },
  { key: "personal-training", label: "Personal Training", note: "Sessions and leads" },
  { key: "commissions", label: "Commissions", note: "Personal training and group fitness" },
  { key: "billing", label: "Billing", note: "Collections and past due" },
];

/**
 * Bump when the default set of pages changes for everyone. Module switches saved under an
 * older number are ignored, so a new default (like parking Check-ins for the Time Off launch)
 * takes effect; saving Settings › Modules again stores the new number.
 */
export const MODULES_REV = 2;
