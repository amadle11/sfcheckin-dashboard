/** "floor" is Floor staff (the Time Off calendar only); "staff" is anyone else on staff, with pages picked per person. */
export type Role = "admin" | "executive" | "manager" | "staff" | "floor";

export interface AppUser {
  email: string; // lowercased, also the id
  name: string; // shown on the board and used to match owners
  role: Role;
  /** The pages this person can open (PageKey values). Admins see every page regardless. */
  pages?: string[];
  /** Older records: extra menus on top of the role. Only read when `pages` is missing. */
  menus: string[];
  active: boolean;
  createdAt: string;
  invitedAt?: string;
  invitedBy?: string;
}

export type ItemType = "project" | "task";
export type Priority = "P1" | "P2" | "P3";
export type Status = "not_started" | "in_progress" | "blocked" | "done";
export type Visibility = "team" | "private";

export interface ItemUpdate {
  id: string;
  at: string;
  author: string; // display name
  authorEmail: string;
  text: string;
  statusFrom?: Status;
  statusTo?: Status;
}

export interface Item {
  id: string;
  title: string;
  description: string;
  type: ItemType;
  parentId?: string; // a task can belong to a project
  owners: string[]; // display names
  priority: Priority;
  rank: number; // order within a priority, lower comes first
  status: Status;
  blockedReason?: string;
  targetDate?: string; // YYYY-MM-DD
  visibility: Visibility;
  createdBy: string; // email
  createdAt: string;
  updatedAt: string;
  completedAt?: string;
  watchers: string[]; // emails
  deletedAt?: string;
  updates: ItemUpdate[];
}

export const STATUS_LABEL: Record<Status, string> = {
  not_started: "Not started",
  in_progress: "In progress",
  blocked: "Blocked",
  done: "Done",
};

export const PRIORITY_LABEL: Record<Priority, string> = {
  P1: "P1 · Now",
  P2: "P2 · Next",
  P3: "P3 · Later",
};

// ------------------------------------------------------------------ time off

/** Kinds of time off. Admins edit the list on the Settings page; these are the starting ones. */
export type TimeOffType = string;
export const DEFAULT_TIME_OFF_TYPES: TimeOffType[] = ["Vacation", "PTO"];
export type TimeOffStatus = "pending" | "approved" | "rejected" | "cancelled";

export const TIME_OFF_STATUS_LABEL: Record<TimeOffStatus, string> = {
  pending: "Waiting for approval",
  approved: "Approved",
  rejected: "Not approved",
  cancelled: "Cancelled",
};

export interface TimeOffRequest {
  id: string;
  staffName: string;
  staffEmail?: string; // lowercased
  type: TimeOffType;
  start: string; // YYYY-MM-DD
  end: string; // YYYY-MM-DD, inclusive
  days: number; // calendar days, inclusive, like the sheet
  note?: string;
  status: TimeOffStatus;
  submittedAt: string;
  submittedBy: string; // email, or "sheet" for imported rows
  decidedAt?: string;
  decidedBy?: string; // display name
  decisionNote?: string;
  notifiedAt?: string; // when the requester was emailed the decision
  source: "app" | "sheet";
}

export interface Holiday {
  date: string; // YYYY-MM-DD, also the id
  name: string;
}

/** Floor staff roster (the sheet's Resources tab). */
export interface StaffMember {
  id: string;
  name: string;
  email?: string;
  phone?: string;
  active: boolean;
}

// ------------------------------------------------------------------ settings

/** Everything an admin can change on the Settings page instead of in code. */
export interface AppSettings {
  mail: {
    gmail?: string; // the Gmail account the app sends from
    appPassword?: string; // a Google app password for that account; never shown again once saved
    fromName: string;
  };
  timeOff: {
    types: TimeOffType[];
    maxDays: number; // longest single request
    backdateDays: number; // how far back staff can log a day they already took
    emailManagersOnRequest: boolean;
    emailStaffOnDecision: boolean;
    /** Copy everyone who manages time off on approve/reject emails (the old sheet copied the managers). */
    ccManagersOnDecision?: boolean;
    /** Extra addresses copied on approve/reject emails. */
    decisionCc?: string[];
    /** The Monday report (was the sheet's "Weekly Time-Off Report" script). */
    weeklyReport?: boolean;
    weeklyReportDay?: number; // 0 = Sunday … 6 = Saturday, gym time
    weeklyReportHour?: number; // 0–23, gym time
    /** Who gets it. Empty means everyone who manages time off. */
    weeklyReportTo?: string[];
    /** The gym-time date it last went out, so it goes once a week. */
    weeklyReportSentOn?: string;
    /** Copy requests from the old Google Sheet until the team uses the app. Turns itself off at the first request made in the app. */
    sheetSync?: boolean;
    sheetSyncId?: string; // the INTERNAL time-off spreadsheet
    sheetSyncedAt?: string;
    sheetSyncResult?: string; // one line for Settings
    sheetSyncStopped?: string; // why it turned itself off
    /** Names removed from the roster, so the sheet copy doesn't bring them back. Lowercased. */
    removedStaff?: string[];
  };
  athletics: AthleticsSettings;
  /** Pages switched on or off under Settings › Modules (PageKey → on). Missing means the page's default. */
  modules?: Record<string, boolean>;
  /** Which MODULES_REV the switches above were saved under. */
  modulesRev?: number;
  /** Key the scheduled ABC import uses to ask the app to send new-member alerts. */
  jobKey?: string;
  updatedAt?: string;
  updatedBy?: string;
}

export const DEFAULT_SETTINGS: AppSettings = {
  mail: { fromName: "Signature Fitness" },
  timeOff: { types: DEFAULT_TIME_OFF_TYPES, maxDays: 31, backdateDays: 30, emailManagersOnRequest: true, emailStaffOnDecision: true, ccManagersOnDecision: true, decisionCc: [], weeklyReport: true, weeklyReportDay: 1, weeklyReportHour: 7, weeklyReportTo: [], sheetSync: true, sheetSyncId: "1rRsOL1THnNDLRuQBX_0Y8wIz4MDBUKLMRRAvkxlFaSc" },
  athletics: { membershipTypes: [], nameContains: ["Athletic"], alertsOn: false, alertEmails: [] },
};

// ---------------------------------------------------------------- athletics

/** Which ABC memberships count as Athletics, and who hears about new ones. Set on Settings. */
export interface AthleticsSettings {
  membershipTypes: string[]; // exact ABC membership type names
  nameContains: string[]; // or any membership type whose name contains one of these
  alertsOn: boolean;
  alertEmails: string[];
  alertCc?: string[]; // copied on every new-member email
  alertsFrom?: string; // YYYY-MM-DD: members who joined before this never trigger an email
}

/** A note staff keep about one member. Stored in the app, not in ABC. */
export interface MemberNote {
  id: string;
  memberId: string; // ABC member id
  text: string;
  author: string; // display name
  authorEmail: string;
  createdAt: string;
  updatedAt?: string;
}

/** One new-member email already sent, so nobody is emailed twice. Id is the ABC member id. */
export interface MemberAlert {
  memberId: string;
  signDate: string | null;
  sentAt: string;
  sentTo: string[];
}
