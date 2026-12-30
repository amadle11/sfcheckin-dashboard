/**
 * "floor" is Floor staff (the Time Off calendar only); "instructor" and "coordinator" are Group
 * Fitness; "staff" is anyone else on staff, with pages picked per person.
 */
export type Role = "admin" | "executive" | "manager" | "coordinator" | "staff" | "instructor" | "floor";

export interface AppUser {
  email: string; // lowercased, also the id
  name: string; // shown on the board and used to match owners
  role: Role;
  /** The pages this person can open (PageKey values). Admins see every page regardless. */
  pages?: string[];
  /** Older records: extra menus on top of the role. Only read when `pages` is missing. */
  menus: string[];
  /** Group Fitness areas this person schedules and sees numbers for. Empty or missing means all. */
  gfAreas?: string[];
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
  groupFitness?: GfSettings;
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

// ------------------------------------------------------------- group fitness

/** Where the sheets live and how far ahead the schedule runs. Set on Group Fitness › Setup. */
export interface GfSettings {
  sheetId: string; // "Group Fitness Numbers": the Template - Studio / Crossfit / Yoga tabs
  summarySheetId: string; // "Group Fitness Summary": the Rates tab
  weeksAhead: number; // how far ahead the schedule and My classes show
  importedAt?: string;
  importResult?: string;
  logImportedAt?: string; // the class log: subs, cancellations, headcounts, sign-ins
  logResult?: string;
}

export const DEFAULT_GF_SETTINGS: GfSettings = {
  sheetId: "1F9j3DXfs9YgpeTURiRcT1bX-6TqX-yg0pRvQ_IYT5Yc",
  summarySheetId: "1kfx78AeFCT16-S1H_P_mPCG-iHOoliurmgxKueQB-PU",
  weeksAhead: 8,
};

/** A room or program with its own schedule: Studio, Yoga, CrossFit. */
export interface GfArea {
  id: string;
  name: string;
  order: number;
  active: boolean;
  /** Members sign in by name here (CrossFit), instead of only a headcount. */
  signIn?: boolean;
}

export interface GfClassType {
  id: string;
  name: string;
  areaId: string;
  /** Reports group by this when set, e.g. Spin x Sculpt counts as Cycling. */
  reportGroup?: string;
  firstDate?: string; // YYYY-MM-DD, when the class started
  active: boolean;
}

export interface GfRate {
  from: string; // YYYY-MM-DD
  perClass: number;
  perHead?: number; // extra for every person who attends
}

export interface GfInstructor {
  id: string;
  name: string; // what staff see
  payrollName?: string; // as payroll knows them, e.g. "Klineburger III, Joseph F"
  email?: string; // lowercased; links their sign-in to My classes
  areaIds: string[];
  rates: GfRate[]; // newest first
  active: boolean;
}

/** One line of the weekly template: this class, at this time, every week from `from`. */
export interface GfSlot {
  id: string;
  areaId: string;
  weekday: number; // 0 = Sunday … 6 = Saturday
  time: string; // HH:MM, 24h, gym time
  minutes?: number; // missing when nobody has said how long it is
  classTypeId: string;
  instructorId?: string;
  from: string; // YYYY-MM-DD, first week it runs
  to?: string; // YYYY-MM-DD, last day it runs (inclusive)
}

/**
 * A change to one class on one day: a sub, a cancellation, or an extra class. Classes the
 * template makes have no record until something changes, so the id is `${date}_${slotId}`.
 */
export interface GfClassChange {
  id: string;
  date: string;
  slotId?: string; // missing for an extra class
  areaId: string;
  classTypeId: string;
  time: string;
  minutes?: number;
  instructorId?: string;
  /** Who was on the schedule that day, when the sheet's log says so. Otherwise the template's instructor. */
  regularId?: string;
  cancelled: boolean;
  note?: string;
  /** Copied from the sheets. Gone once someone changes it here, so a later copy leaves it alone. */
  source?: "sheet";
  updatedBy: string; // display name
  updatedAt: string;
}

/** Someone on a class's sign-in list. */
export interface GfPerson {
  id: string;
  name: string;
  /** Not a regular member: owes for the class, paid for it, is trying it, or someone has to look into it. */
  flag?: "charge" | "paid" | "prospect" | "check";
  note?: string;
  /** Charge or check that's been dealt with. */
  settled?: { by: string; at: string };
}

/** Who came to one class on one day. The id is the class's key, like GfClassChange. */
export interface GfAttendance {
  id: string;
  date: string; // YYYY-MM-DD
  areaId: string;
  classTypeId: string;
  time: string;
  /** The headcount. Missing until someone enters it or closes the sign-in. */
  count?: number;
  people: GfPerson[];
  closed?: boolean; // the sign-in is finished
  open?: boolean; // someone on it still has to be charged or checked
  source?: "sheet";
  updatedBy: string;
  updatedAt: string;
}
