<?php

namespace Drupal\makerspace_snapshot\EarlyWarning;

use Drupal\Component\Datetime\TimeInterface;
use Drupal\Core\Config\ConfigFactoryInterface;
use Drupal\Core\Database\Connection;
use Drupal\Core\State\StateInterface;
use Drupal\update\UpdateManagerInterface;
use GuzzleHttp\ClientInterface;
use Psr\Log\LoggerInterface;

/**
 * Nightly readings of the site's key flows, with Slack tripwires.
 *
 * Why this exists: the weekly workflow-health sweep (scripts/workflow-health.sh
 * in the site repo) is an audit. Someone has to run it, read ~85 lines and
 * remember last week's numbers. It kept no history, so "is 411% worse?" took
 * detective work, and four of its six alarming lines on 2026-10-27 were the
 * checks themselves being wrong. This service is the other half:
 *
 * - Every night it records one reading per metric in ms_early_warning_reading,
 *   so the weekly read can compare against last week instead of memory.
 * - A short list of tripwires — things that should never happen in a normal
 *   week — post to Slack when they trip, repeat every few days while tripped,
 *   and post once more when they clear. Thresholds were set from 26 weeks of
 *   live history (2026-04 → 2026-10); the "lowest normal" figure in each
 *   message is that history's minimum.
 * - Notices fire once per item for things a person should look at but that are
 *   not failures: a billing plan nobody has seen before, a new member whose
 *   email cannot receive mail.
 *
 * Everything here asks "did the thing happen?" rather than "was there an
 * error?": the failures that cost us most (reminders dead Apr–Jul 2026, the
 * digest stall of 2026-08-19) wrote no error at all.
 */
class EarlyWarningMonitor {

  /**
   * One row per metric per day.
   */
  public const TABLE = 'ms_early_warning_reading';

  /**
   * Site-timezone date (Y-m-d) of the last nightly run.
   */
  protected const STATE_LAST_RUN = 'makerspace_snapshot.early_warning.last_run';

  /**
   * Tripped tripwires: [key => ['since' => ts, 'alerted' => ts]].
   */
  protected const STATE_TRIPPED = 'makerspace_snapshot.early_warning.tripped';

  /**
   * Billing-plan term ids already seen. NULL until the first run seeds it.
   */
  protected const STATE_KNOWN_PLANS = 'makerspace_snapshot.early_warning.known_plans';

  /**
   * Member uids already checked for a bad email: [uid => ts].
   */
  protected const STATE_CHECKED_MEMBERS = 'makerspace_snapshot.early_warning.checked_members';

  /**
   * Hour (site timezone) after which the nightly run may start.
   *
   * Late enough that the member-success daily snapshot (which new_members_7d
   * reads) has normally run.
   */
  public const RUN_AFTER_HOUR = 6;

  /**
   * Days between reminders while a tripwire stays tripped.
   */
  public const REPEAT_DAYS = 3;

  /**
   * Readings older than this are deleted.
   */
  protected const KEEP_DAYS = 400;

  /**
   * Default channel: #infrastructure, where the access box already alerts.
   *
   * Override with makerspace_snapshot.settings:early_warning_channel.
   */
  public const DEFAULT_CHANNEL = 'CN2TD49HR';

  /**
   * Default Slack ID mentioned when a tripwire first trips: JR.
   *
   * Was @staff (S014AFFKAF4) until 2026-11-30: every tripwire is a developer
   * item staff cannot act on, and staff asked for the pings to stop.
   * Override with makerspace_snapshot.settings:early_warning_mention_group
   * (a user ID U…/W… or a user group ID S…; '' for no mention).
   */
  public const DEFAULT_MENTION_GROUP = 'U02DJKD4F';

  /**
   * The tripwires.
   *
   * 'below' trips when reading < value, 'above' when reading > value. 'guard'
   * names a reading that must be at least the given size before the tripwire
   * counts (a percentage of three submissions means nothing). 'normal' is the
   * observed range shown to the reader; 'means' is what to go and look at.
   */
  public const TRIPWIRES = [
    'event_registrations_7d' => [
      'op' => 'below', 'value' => 5,
      'title' => 'Event registrations',
      'normal' => 'lowest normal week: 16',
      'means' => 'CiviCRM event registration or payment is broken, or nothing is on the calendar.',
    ],
    'join_form_7d' => [
      'op' => 'below', 'value' => 3,
      'title' => 'Join form submissions',
      'normal' => 'lowest normal week: 6',
      'means' => 'the join page or its form is broken.',
    ],
    'join_unaccounted_pct' => [
      'op' => 'above', 'value' => 75, 'guard' => ['join_form_settled_7d', 5],
      'title' => 'Join form submissions with no website account',
      'normal' => 'normally 0–60%',
      'means' => 'people are filling in the join form but no account is being created for them.',
    ],
    'new_accounts_7d' => [
      'op' => 'below', 'value' => 3,
      'title' => 'New website accounts',
      'normal' => 'lowest normal week: 6',
      'means' => 'account creation (join, event sign-up, instructor application) is broken.',
    ],
    'new_members_7d' => [
      'op' => 'below', 'value' => 3,
      'title' => 'New members',
      'normal' => 'lowest normal week: 5',
      'means' => 'no joins, or the Chargebee → member role sync has stopped.',
    ],
    'member_snapshot_age_days' => [
      'op' => 'above', 'value' => 1,
      'title' => 'Days since the member-success snapshot ran',
      'normal' => 'normally 0',
      'means' => 'the member-success cron stopped; retention and new-member numbers are stale.',
    ],
    'chargebee_sync_log_48h' => [
      'op' => 'below', 'value' => 1,
      'title' => 'Chargebee sync activity in 48 h',
      'normal' => 'normally ~95 a day',
      'means' => 'Chargebee webhooks are not arriving: billing changes are not reaching the site.',
    ],
    'door_events_24h' => [
      'op' => 'below', 'value' => 20,
      'title' => 'Door events in 24 h',
      'normal' => 'lowest normal day: 54',
      'means' => 'door controllers or the access logger are down.',
    ],
    // Was 'reminders_days_since' (days since CiviCRM sent any reminder).
    // Since 2026-10-20 class reminders come from instructor_companion, so
    // CiviCRM only sends thank-yous and meetup reminders and quiet days are
    // normal: it tripped 11-06 and 11-15 with the job running every 8 min.
    // The failure it was for is the job stopping, so read that directly.
    // A disabled job counts too: its last run keeps getting older.
    'reminder_job_hours_since' => [
      'op' => 'above', 'value' => 6,
      'title' => 'Hours since the CiviCRM reminder job last ran',
      'normal' => 'normally under 1; it runs every few minutes',
      'means' => 'the CiviCRM Send Scheduled Reminders job has stopped or been switched off: thank-you emails and meetup reminders are not going out.',
    ],
    'mail_giveups_24h' => [
      'op' => 'above', 'value' => 0,
      'title' => 'Website emails given up on in 24 h',
      'normal' => 'normally 0',
      'means' => 'emails were never delivered; several in a row means the mail transport is down.',
    ],
    // 2026-11-29: a meetup's door-code email named no room, the guest got a
    // list of all three, guessed the patio and left. event_access_unifi logs
    // one "No room on file" line a day for each event in the next two weeks
    // that has door passes out and no room, from its reservation or its
    // CiviCRM location.
    'events_without_room' => [
      'op' => 'above', 'value' => 0,
      'title' => 'Upcoming classes or meetups whose door-code email cannot name a room',
      'normal' => 'always 0',
      'means' => 'registrants get a list of every room and have to guess. Reserve the room on the event, or name it in the event location. Which events: Recent log messages of type event_access_unifi, or drush event-access:rooms.',
    ],
    // 2026-11-24: a declined card left a $104 workshop seat Registered, with
    // an active door code, and nobody knew until the person wrote in.
    // makehaven_event_capacity now cancels such registrations when the
    // payment turns Failed, so any upcoming one is the release not running.
    'registered_with_failed_payment' => [
      'op' => 'above', 'value' => 0,
      'title' => 'Upcoming class registrations holding a seat with only a failed payment',
      'normal' => 'always 0',
      'means' => 'someone whose card was declined still holds a seat and a door code. Check the registration in CiviCRM (Contributions: status Failed), then cancel it or record the payment. Recent log messages of type makehaven_event_capacity say why the automatic cancel did not run.',
    ],
    // 2026-12-03: the Stripe extension's charge.captured webhook raced the
    // checkout form and recorded ten payments twice (11-01..12-03), so
    // CiviCRM showed those orders paid twice. charge.captured is now held for
    // the scheduled job (patches/civicrm-stripe-delay-charge-captured.patch);
    // a pair means the patch was lost in an extension update, or the job ran
    // inside the few seconds the form was saving.
    'stripe_charge_recorded_twice' => [
      'op' => 'above', 'value' => 0,
      'title' => 'Stripe charges recorded as two payments on one order (last 3 days)',
      'normal' => 'always 0',
      'means' => 'CiviCRM shows an order paid twice for one card charge; revenue reports count it twice. Stripe charged once. Check that web/extensions/com.drastikbydesign.stripe/CRM/Stripe/Webhook.php still lists charge.captured as delayed, then cancel the copy the checkout form recorded (the payment with no order reference) on the contribution; the copy from the webhook has the amount Stripe charged and its fee.',
    ],
    // 2026-12-03: from the CiviCRM 6.20 upgrade (11-19) every discounted
    // class order was saved at full price over its discounted line items
    // (5164, 5176, 5192, 5196); Stripe charged the right amount. Fixed by
    // patches/civicrm-core-event-total-from-submitted-lines.patch. Over 60
    // days of live data this reading flagged exactly those four orders.
    'order_total_differs_from_lines' => [
      'op' => 'above', 'value' => 0,
      'title' => 'Orders whose total differs from their line items (last 3 days)',
      'normal' => 'always 0',
      'means' => 'An order was saved at a different total than the tickets or items on it, so revenue reports and receipts are wrong; usually a discount code ignored by the order total. Check that the civicrm-core patch civicrm-core-event-total-from-submitted-lines.patch still applies after a CiviCRM update, then set the contribution total and its payment to what Stripe charged.',
    ],
    // 2026-11-30: stained glass students typed their emailed door code and
    // were refused, then rang the bell. Passes moved on to a class's next
    // session had lost their PIN on the UniFi console (23 passes, three
    // classes). event_access_unifi checks hourly that every pass opening in
    // the next two days still has its PIN, puts the emailed code back, and
    // logs one "Door code missing on the console" line per pass it finds.
    'door_codes_missing_24h' => [
      'op' => 'above', 'value' => 0,
      'title' => 'Class door codes found missing on the UniFi console in 24 h',
      'normal' => 'always 0',
      'means' => 'an emailed door code was not on the console and would have been refused at the front door. The hourly check puts it back; repeats mean something keeps removing codes. Which passes: Recent log messages of type event_access_unifi.',
    ],
    // 2026-11-30: a member asked how to pay a $5 late fee and could not. The
    // card had been declined, the fee was held for good, and the member was
    // blocked from borrowing with nowhere to pay. Five members were, the
    // oldest since July. lending_library logs one "Fee block over 7 days"
    // line a day for each member who has owed a fee for more than a week.
    'lending_fee_blocked_over_7d' => [
      'op' => 'above', 'value' => 0,
      'title' => 'Members blocked from borrowing by a lending fee unpaid for over a week',
      'normal' => 'always 0',
      'means' => 'the card charge is not collecting it (declined, no card, held, or the tool never came back) and the member cannot borrow. Library Console, Queued for Monday\'s Card Charge, shows who and why: release the hold, mark it paid, waive it, or ask for the tool back.',
    ],
    // 2026-12-07: a library battery stayed "borrowed" against Bob McGonigle
    // with no loan behind it (a fee refund on someone else's old return had
    // closed his loan), and the return form had charged two members for
    // batteries on the spot. A battery out with a member now always has an
    // open tool loan, or a due date because they kept it after the tool came
    // back; past that date cron charges it and marks it missing.
    'batteries_out_untracked' => [
      'op' => 'above', 'value' => 0,
      'title' => 'Library batteries checked out with no open loan and no due date',
      'normal' => 'always 0',
      'means' => 'a battery is recorded as with a member but nothing will remind or charge them: its loan was closed some other way, or a kept battery is more than 31 days past its due date (a day past the replacement charge, lending_library overdue_charge_days 30) and was not charged. /library/batteries, Borrowed: return the battery, or reopen the loan if the member still has the tool.',
    ],
    // 2026-11-30: a zone page listed thirteen tools that had left years ago
    // ("Jig Saw (gone)"), while the replacement tools were never added to it.
    // Tool pages now hide Gone tools, so these two catch the zone lists
    // drifting away from the shop floor.
    'zones_listing_gone_tools' => [
      'op' => 'above', 'value' => 0,
      'title' => 'Rooms or zones still listing tools marked Gone',
      'normal' => 'always 0',
      'means' => 'a tool left but its room or zone still lists it. Members no longer see it, but the zone list is out of date. Edit the zone (/rooms/zones) and remove it from Set.',
    ],
    'new_tools_without_zone_30d' => [
      'op' => 'above', 'value' => 0,
      'title' => 'Tool pages added in the last 30 days that no room or zone lists',
      'normal' => 'always 0',
      'means' => 'a new tool page says nothing about where the tool is, and room bookings will not block it. Add it to its zone\'s Set (/rooms/zones); use Location for the exact spot.',
    ],
    'quiz_completions_7d' => [
      'op' => 'below', 'value' => 5,
      'title' => 'Quiz completions',
      'normal' => 'normally 70–170 a week',
      'means' => 'the quiz module is broken (it carries a Drupal 11 patch).',
    ],
    'watchdog_peak_hour_24h' => [
      'op' => 'above', 'value' => 750,
      'title' => 'Log rows in the busiest hour (one message type)',
      'normal' => 'normally under 400',
      'means' => 'something is looping and writing to the log.',
    ],
    // 2026-11-04: a script created custom field 131 on live without its
    // column, and every contact view, logged-in event registration and join
    // failed for 17 hours until staff noticed.
    'civicrm_custom_fields_missing_column' => [
      'op' => 'above', 'value' => 0,
      'title' => 'Active CiviCRM custom fields with no database column',
      'normal' => 'always 0',
      'means' => 'CiviCRM will fail on every page that loads that field group (contact view, registration, join). Add the column (see civicrm_custom_field.column_name) or disable the field.',
    ],
    // Gift cards (2026-11-19): the Jumpstart is sold on its own page but used
    // on a GEMS cohort, so unpublishing or filling the cohorts silently
    // strands every card sold. Read only while the Jumpstart page is on.
    // Full check: drush mh:gift-card-preflight.
    'jumpstart_open_gems_cohorts' => [
      'op' => 'below', 'value' => 1,
      'title' => 'GEMS cohorts a Jumpstart card can be used on',
      'normal' => 'at least 1 while the Jumpstart is on sale',
      'means' => 'no GEMS cohort is public, open for registration and has a seat, so Jumpstart buyers cannot use the GEMS half. Publish a cohort or take the Jumpstart page down.',
    ],
    'gift_card_orders_without_card' => [
      'op' => 'above', 'value' => 0,
      'title' => 'Paid gift card orders with no card',
      'normal' => 'always 0',
      'means' => 'a buyer paid and has no working code. Run drush mh:gift-card-preflight; cron should issue it, so cron or the ledger is failing.',
    ],
    'gift_card_codes_on_after_use' => [
      'op' => 'above', 'value' => 0,
      'title' => 'Used or void gift cards whose discount code still works',
      'normal' => 'always 0',
      'means' => 'a spent or refunded card can still be used at registration. drush mh:gift-card-check <code> on each.',
    ],
    // 2026-11-23: flag and fullcalendar_view sat on unsupported releases for
    // a month. Drupal's own update email did say so, weekly, to admin@, where
    // it landed under a filter label unread. Read from the same data
    // (/admin/reports/updates, refreshed weekly by update.settings).
    'contrib_unsupported' => [
      'op' => 'above', 'value' => 0,
      'title' => 'Modules or themes on an unsupported or revoked release',
      'normal' => 'always 0',
      'means' => 'a release we run gets no more fixes, security ones included. See /admin/reports/updates and stage an update.',
    ],
    'contrib_security_updates' => [
      'op' => 'above', 'value' => 0,
      'title' => 'Modules, themes or core with a security update not installed',
      'normal' => '0 except the days between a release and our deploy',
      'means' => 'a published security fix is not on the site. See /admin/reports/updates and stage it with the next deploy.',
    ],
  ];

  /**
   * Tripwires checked every hour, not nightly: breakage people hit live.
   *
   * Same shape as TRIPWIRES.
   */
  public const HOURLY_TRIPWIRES = [
    // Replayed hourly on live watchdog 2026-09-18 → 2026-11-04: trips on
    // 10-07 and 10-08 (event registration failing, unreported), 11-04 (the
    // missing column; trips at 02:00 UTC, ~75 min in, vs 15 h until staff
    // reported it) and once falsely on 10-02 (3 logged-out bots in an hour).
    // Everyday CiviCRM noise ("session expired", bad event id) is not a
    // database error and never counts. Nor does a deadlock writing
    // civicrm_cache (INSERT, INSERT IGNORE or UPDATE, by CiviCRM version):
    // two requests filling the same cache entry at once, nothing broken.
    // 2026-11-30 tripped and @staff-pinged on four of them. Replayed on live
    // 10-19 → 11-30 with them excluded: 11-04 still 14 people, every other
    // day 0–1.
    'civicrm_db_error_people_6h' => [
      'op' => 'above', 'value' => 2,
      'title' => 'People hitting a CiviCRM database error in the last 6 h',
      'normal' => 'normally 0–2',
      'means' => 'CiviCRM pages are failing for staff or members (contact view, event registration, join). Check recent "civicrm" log entries for "Invalid Query" / "DB Error".',
    ],
  ];

  /**
   * Hours before a still-tripped hourly wire is posted again.
   */
  public const HOURLY_REPEAT_HOURS = 12;

  /**
   * State: the hour the hourly check last ran ('Y-m-d H').
   */
  protected const STATE_LAST_HOURLY_RUN = 'makerspace_snapshot.early_warning.last_hourly_run';

  /**
   * State: tripped hourly tripwires, same shape as STATE_TRIPPED.
   */
  protected const STATE_TRIPPED_HOURLY = 'makerspace_snapshot.early_warning.tripped_hourly';

  /**
   * Optional: makerspace_email_guard's checker, for typo-domain suggestions.
   *
   * @var object|null
   */
  protected $emailChecker = NULL;

  public function __construct(
    protected Connection $database,
    protected ConfigFactoryInterface $configFactory,
    protected LoggerInterface $logger,
    protected ClientInterface $httpClient,
    protected StateInterface $state,
    protected TimeInterface $time,
  ) {}

  /**
   * Setter injection: makerspace_email_guard is optional.
   */
  public function setEmailChecker($checker = NULL): void {
    $this->emailChecker = $checker;
  }

  /**
   * Cron entry point: runs once a day after RUN_AFTER_HOUR.
   */
  public function runIfDue(): void {
    $now = $this->time->getRequestTime();
    $today = date('Y-m-d', $now);
    if ((int) date('G', $now) < self::RUN_AFTER_HOUR || $this->state->get(self::STATE_LAST_RUN) === $today) {
      return;
    }
    // Recorded before the run, not after: a run killed half way must not
    // retry on every cron tick for the rest of the day.
    $this->state->set(self::STATE_LAST_RUN, $today);
    $this->run(TRUE);
  }

  /**
   * Cron entry point for HOURLY_TRIPWIRES: at most once per clock hour.
   */
  public function runHourlyIfDue(): void {
    $hour = date('Y-m-d H', $this->time->getRequestTime());
    if ($this->state->get(self::STATE_LAST_HOURLY_RUN) === $hour) {
      return;
    }
    $this->state->set(self::STATE_LAST_HOURLY_RUN, $hour);
    $this->runHourly(TRUE);
  }

  /**
   * Hourly tripwires. Readings are not stored in the nightly history.
   *
   * @param bool $act
   *   FALSE: read-only (nothing written, nothing posted).
   *
   * @return array
   *   Same shape as run().
   */
  public function runHourly(bool $act): array {
    $now = $this->time->getRequestTime();
    $readings = $this->takeReadings($this->hourlyProbes());
    $tripped = self::evaluate($readings, self::HOURLY_TRIPWIRES);
    $previous = $this->state->get(self::STATE_TRIPPED_HOURLY, []);
    $plan = self::plan($tripped, is_array($previous) ? $previous : [], $now, self::HOURLY_REPEAT_HOURS * 3600);
    $result = [
      'date' => date('Y-m-d H:i', $now),
      'readings' => $readings,
      'tripped' => $tripped,
      'plan' => $plan,
      'notices' => [],
      'unreadable' => array_keys(array_filter($readings, static fn ($v) => $v === NULL)),
    ];
    if (!$act) {
      return $result;
    }
    $this->state->set(self::STATE_TRIPPED_HOURLY, $plan['state']);
    foreach ($tripped as $line) {
      $this->logger->warning('Early warning tripped: @line', ['@line' => $line]);
    }
    $message = self::formatMessage($result, $this->mentionGroup());
    if ($message !== NULL) {
      $this->postToSlack($message);
    }
    return $result;
  }

  /**
   * Probes for HOURLY_TRIPWIRES.
   */
  protected function hourlyProbes(): array {
    // A person is a uid, or the client address when logged out. The message
    // text is in the serialized variables ('%message').
    return [
      'civicrm_db_error_people_6h' => ['requires' => 'watchdog', 'sql' => "SELECT COUNT(DISTINCT IF(uid > 0, CONCAT('u', uid), CONCAT('ip', hostname))) FROM watchdog WHERE type = 'civicrm' AND timestamp >= UNIX_TIMESTAMP() - 6*3600 AND (variables LIKE '%Invalid Query%' OR variables LIKE '%DB Error%') AND variables NOT REGEXP 'DB Error: deadlock (INSERT|INSERT IGNORE|UPDATE|DELETE|REPLACE)( INTO| FROM)? civicrm_cache '"],
    ];
  }

  /**
   * Takes today's readings and, with $act, records them and alerts.
   *
   * @param bool $act
   *   FALSE: read-only (nothing written, nothing posted).
   *
   * @return array
   *   ['date', 'readings', 'tripped', 'plan', 'notices', 'unreadable'].
   */
  public function run(bool $act): array {
    $now = $this->time->getRequestTime();
    $readings = $this->takeReadings();
    $unreadable = array_keys(array_filter($readings, static fn ($v) => $v === NULL));
    $tripped = self::evaluate($readings);
    $previous = $this->state->get(self::STATE_TRIPPED, []);
    $plan = self::plan($tripped, is_array($previous) ? $previous : [], $now, self::REPEAT_DAYS * 86400);
    $notices = array_merge($this->planNotices($act), $this->memberEmailNotices($act));

    $result = [
      'date' => date('Y-m-d', $now),
      'readings' => $readings,
      'tripped' => $tripped,
      'plan' => $plan,
      'notices' => $notices,
      'unreadable' => $unreadable,
    ];
    if (!$act) {
      return $result;
    }

    $this->record($result['date'], $readings, $tripped, $now);
    $this->state->set(self::STATE_TRIPPED, $plan['state']);
    foreach ($tripped as $key => $line) {
      $this->logger->warning('Early warning tripped: @line', ['@line' => $line]);
    }
    $message = self::formatMessage($result, $this->mentionGroup());
    if ($message !== NULL) {
      $this->postToSlack($message);
    }
    return $result;
  }

  /**
   * The metric queries. Each returns one number.
   *
   * 'requires' names a table the query needs; when it is missing (a local or
   * test site without CiviCRM or member_success) the reading is skipped, not
   * reported as broken.
   */
  protected function probes(): array {
    $join = "s.uri LIKE '%join-makehaven%'";
    // Submissions 1–8 days old: a day's grace for someone mid-way through.
    $settled = "s.created BETWEEN UNIX_TIMESTAMP() - 8*86400 AND UNIX_TIMESTAMP() - 86400";
    return [
      'event_registrations_7d' => ['requires' => 'civicrm_participant', 'sql' => "SELECT COUNT(*) FROM civicrm_participant WHERE register_date >= NOW() - INTERVAL 7 DAY"],
      'join_form_7d' => ['requires' => 'webform_submission', 'sql' => "SELECT COUNT(*) FROM webform_submission s WHERE $join AND s.created >= UNIX_TIMESTAMP() - 7*86400"],
      'join_form_settled_7d' => ['requires' => 'webform_submission', 'sql' => "SELECT COUNT(*) FROM webform_submission s WHERE $join AND $settled"],
      'join_form_no_account_7d' => ['requires' => 'webform_submission', 'sql' => "SELECT COUNT(*) FROM webform_submission s JOIN webform_submission_data d ON d.sid = s.sid AND d.name = 'email' WHERE $join AND $settled AND NOT EXISTS (SELECT 1 FROM users_field_data u WHERE u.mail = TRIM(d.value))"],
      'new_accounts_7d' => ['sql' => "SELECT COUNT(*) FROM users_field_data WHERE uid > 0 AND created >= UNIX_TIMESTAMP() - 7*86400"],
      'new_members_7d' => ['requires' => 'ms_member_success_snapshot', 'sql' => "SELECT COUNT(*) FROM (SELECT uid, MIN(snapshot_date) first_seen FROM ms_member_success_snapshot GROUP BY uid) t WHERE first_seen >= DATE_FORMAT(NOW() - INTERVAL 7 DAY, '%Y-%m-%d')"],
      'member_snapshot_age_days' => ['requires' => 'ms_member_success_snapshot', 'sql' => "SELECT DATEDIFF(NOW(), MAX(snapshot_date)) FROM ms_member_success_snapshot WHERE snapshot_type = 'daily'"],
      'payment_failed_now' => ['requires' => 'ms_member_success_snapshot', 'sql' => "SELECT COUNT(*) FROM ms_member_success_snapshot WHERE snapshot_type = 'daily' AND payment_failed = 1 AND snapshot_date = (SELECT MAX(snapshot_date) FROM ms_member_success_snapshot WHERE snapshot_type = 'daily')"],
      'paying_not_setup_open' => ['requires' => 'ms_billing_mismatch', 'sql' => "SELECT COUNT(*) FROM ms_billing_mismatch WHERE IFNULL(resolved_ts, 0) = 0 AND IFNULL(dismissed_ts, 0) = 0"],
      'chargebee_sync_log_48h' => ['requires' => 'watchdog', 'sql' => "SELECT COUNT(*) FROM watchdog WHERE type = 'chargebee_status_sync' AND timestamp >= UNIX_TIMESTAMP() - 2*86400"],
      'door_events_24h' => ['requires' => 'access_control_log_field_data', 'sql' => "SELECT COUNT(*) FROM access_control_log_field_data WHERE created >= UNIX_TIMESTAMP() - 86400"],
      'reminder_job_hours_since' => ['requires' => 'civicrm_job', 'sql' => "SELECT TIMESTAMPDIFF(HOUR, MAX(last_run), NOW()) FROM civicrm_job WHERE api_action = 'send_reminder'"],
      'mail_giveups_24h' => ['requires' => 'watchdog', 'sql' => "SELECT COUNT(*) FROM watchdog WHERE type = 'makerspace_mail_retry' AND message LIKE 'Giving up%' AND timestamp >= UNIX_TIMESTAMP() - 86400"],
      // One line per event per day; 26 hours so a late cron run still counts.
      'events_without_room' => ['requires' => 'watchdog', 'sql' => "SELECT COUNT(DISTINCT variables) FROM watchdog WHERE type = 'event_access_unifi' AND message LIKE 'No room on file%' AND timestamp >= UNIX_TIMESTAMP() - 26*3600"],
      // Counted registration on an event not yet started whose payments
      // include a Failed one and none that took money. An additional
      // participant is judged by the payments of whoever registered them.
      'registered_with_failed_payment' => ['requires' => 'civicrm_participant_payment', 'sql' => "SELECT COUNT(DISTINCT p.id) FROM civicrm_participant p JOIN civicrm_participant_status_type st ON st.id = p.status_id AND st.is_counted = 1 JOIN civicrm_event e ON e.id = p.event_id AND e.start_date >= NOW() JOIN civicrm_participant_payment pp ON pp.participant_id = IFNULL(p.registered_by_id, p.id) JOIN civicrm_contribution c ON c.id = pp.contribution_id JOIN civicrm_option_value s ON s.value = c.contribution_status_id AND s.name = 'Failed' JOIN civicrm_option_group g ON g.id = s.option_group_id AND g.name = 'contribution_status' WHERE p.is_test = 0 AND NOT EXISTS (SELECT 1 FROM civicrm_participant_payment pp2 JOIN civicrm_contribution c2 ON c2.id = pp2.contribution_id JOIN civicrm_option_value s2 ON s2.value = c2.contribution_status_id AND s2.name IN ('Completed', 'Partially paid', 'Refunded', 'Pending refund') JOIN civicrm_option_group g2 ON g2.id = s2.option_group_id AND g2.name = 'contribution_status' WHERE pp2.participant_id = IFNULL(p.registered_by_id, p.id))"],
      // Payments (not refunds) carrying the same Stripe charge id on the same
      // contribution. trxn_date is the charge time for both rows.
      'order_total_differs_from_lines' => ['requires' => 'civicrm_line_item', 'sql' => "SELECT COUNT(*) FROM civicrm_contribution c JOIN (SELECT li.contribution_id, SUM(li.line_total + IFNULL(li.tax_amount, 0)) lines_sum FROM civicrm_line_item li GROUP BY li.contribution_id) x ON x.contribution_id = c.id WHERE c.receive_date >= NOW() - INTERVAL 3 DAY AND c.is_test = 0 AND ABS(c.total_amount - x.lines_sum) >= 0.01"],
      'stripe_charge_recorded_twice' => ['requires' => 'civicrm_financial_trxn', 'sql' => "SELECT COUNT(*) FROM (SELECT eft.entity_id FROM civicrm_financial_trxn ft JOIN civicrm_entity_financial_trxn eft ON eft.financial_trxn_id = ft.id AND eft.entity_table = 'civicrm_contribution' WHERE ft.is_payment = 1 AND ft.total_amount > 0 AND LEFT(ft.trxn_id, 3) = 'ch_' AND ft.trxn_date >= NOW() - INTERVAL 3 DAY GROUP BY eft.entity_id, ft.trxn_id HAVING COUNT(*) > 1) d"],
      'door_codes_missing_24h' => ['requires' => 'watchdog', 'sql' => "SELECT COUNT(*) FROM watchdog WHERE type = 'event_access_unifi' AND message LIKE 'Door code missing on the console%' AND timestamp >= UNIX_TIMESTAMP() - 86400"],
      // One line per member per day; 26 hours so a late cron run still
      // counts. Counted by member (the uid, which sits between "@uid" and
      // "@amount" in the serialized variables), not by line: the amount owed
      // can change between two days' lines. No semicolon may appear in the
      // query text; Drupal refuses one.
      'lending_fee_blocked_over_7d' => ['requires' => 'watchdog', 'sql' => "SELECT COUNT(DISTINCT SUBSTRING_INDEX(SUBSTRING_INDEX(variables, '\"@uid\"', -1), '\"@amount\"', 1)) FROM watchdog WHERE type = 'lending_library' AND message LIKE 'Fee block over 7 days%' AND timestamp >= UNIX_TIMESTAMP() - 26*3600"],
      // Borrowed batteries with no open withdraw/renew for that member and
      // tool, unless kept with a due date that is not over a day past.
      'batteries_out_untracked' => ['requires' => 'battery__field_battery_due', 'sql' => "SELECT COUNT(*) FROM battery__field_battery_status s JOIN battery__field_battery_borrower b ON b.entity_id = s.entity_id LEFT JOIN battery__field_battery_current_item ci ON ci.entity_id = s.entity_id LEFT JOIN battery__field_battery_due d ON d.entity_id = s.entity_id WHERE s.field_battery_status_value = 'borrowed' AND IFNULL(d.field_battery_due_value, 0) < UNIX_TIMESTAMP() - 31*86400 AND NOT EXISTS (SELECT 1 FROM library_transaction__field_library_item i JOIN library_transaction__field_library_borrower lb ON lb.entity_id = i.entity_id JOIN library_transaction__field_library_action a ON a.entity_id = i.entity_id LEFT JOIN library_transaction__field_library_closed c ON c.entity_id = i.entity_id WHERE i.field_library_item_target_id = ci.field_battery_current_item_target_id AND lb.field_library_borrower_target_id = b.field_battery_borrower_target_id AND a.field_library_action_value IN ('withdraw', 'renew') AND IFNULL(c.field_library_closed_value, 0) = 0)"],
      // A Gone tool (or an unpublished one) still in the Set of a live room or
      // zone; counted per link.
      'zones_listing_gone_tools' => ['sql' => "SELECT COUNT(*) FROM node__field_item_set s JOIN node_field_data p ON p.nid = s.entity_id AND p.status = 1 JOIN node__field_item_category pc ON pc.entity_id = p.nid AND pc.deleted = 0 JOIN taxonomy_term_field_data pct ON pct.tid = pc.field_item_category_target_id AND pct.vid = 'item_category' AND pct.name IN ('Zone','Room') LEFT JOIN node__field_item_status ps ON ps.entity_id = p.nid AND ps.deleted = 0 LEFT JOIN taxonomy_term_field_data pst ON pst.tid = ps.field_item_status_target_id JOIN node_field_data c ON c.nid = s.field_item_set_target_id LEFT JOIN node__field_item_status cs ON cs.entity_id = c.nid AND cs.deleted = 0 LEFT JOIN taxonomy_term_field_data cst ON cst.tid = cs.field_item_status_target_id WHERE s.deleted = 0 AND IFNULL(pst.name, '') <> 'Gone' AND (c.status = 0 OR cst.name = 'Gone')"],
      // Rooms, zones, machine units (listed by their tool) and software have
      // no place of their own.
      'new_tools_without_zone_30d' => ['sql' => "SELECT COUNT(*) FROM node_field_data n LEFT JOIN node__field_item_status st ON st.entity_id = n.nid AND st.deleted = 0 LEFT JOIN taxonomy_term_field_data stt ON stt.tid = st.field_item_status_target_id LEFT JOIN node__field_item_category c ON c.entity_id = n.nid AND c.deleted = 0 LEFT JOIN taxonomy_term_field_data ct ON ct.tid = c.field_item_category_target_id WHERE n.type = 'item' AND n.status = 1 AND n.created >= UNIX_TIMESTAMP() - 30*86400 AND IFNULL(stt.name, '') <> 'Gone' AND IFNULL(ct.name, '') NOT IN ('Zone', 'Room', 'Machine Unit', 'Software') AND NOT EXISTS (SELECT 1 FROM node__field_item_set s WHERE s.field_item_set_target_id = n.nid AND s.deleted = 0)"],
      'digest_days_since' => ['requires' => 'civicrm_mailing', 'sql' => "SELECT DATEDIFF(NOW(), MAX(created_date)) FROM civicrm_mailing WHERE name LIKE 'MakeHaven Weekly Digest%'"],
      'quiz_completions_7d' => ['requires' => 'quiz_result', 'sql' => "SELECT COUNT(*) FROM quiz_result WHERE is_invalid = 0 AND time_end >= UNIX_TIMESTAMP() - 7*86400"],
      'badge_requests_7d' => ['sql' => "SELECT COUNT(*) FROM node_field_data WHERE type = 'badge_request' AND created >= UNIX_TIMESTAMP() - 7*86400"],
      'appointments_7d' => ['sql' => "SELECT COUNT(*) FROM node_field_data WHERE type = 'appointment' AND created >= UNIX_TIMESTAMP() - 7*86400"],
      'reservations_7d' => ['sql' => "SELECT COUNT(*) FROM node_field_data WHERE type = 'reservation' AND created >= UNIX_TIMESTAMP() - 7*86400"],
      'lending_checkouts_7d' => ['requires' => 'library_transaction__field_library_action', 'sql' => "SELECT COUNT(*) FROM library_transaction_field_data t JOIN library_transaction__field_library_action a ON a.entity_id = t.id WHERE a.field_library_action_value = 'withdraw' AND t.created >= UNIX_TIMESTAMP() - 7*86400"],
      'store_lines_7d' => ['requires' => 'material_transaction_field_data', 'sql' => "SELECT COUNT(*) FROM material_transaction_field_data WHERE created >= UNIX_TIMESTAMP() - 7*86400"],
      'watchdog_peak_hour_24h' => ['requires' => 'watchdog', 'sql' => "SELECT IFNULL(MAX(c), 0) FROM (SELECT COUNT(*) c FROM watchdog WHERE timestamp >= UNIX_TIMESTAMP() - 86400 AND type NOT IN ('page not found', 'access denied') GROUP BY type, FLOOR(timestamp / 3600)) t"],
      'jumpstart_open_gems_cohorts' => ['requires' => 'makerspace_gift_card', 'sql' => "SELECT IF((SELECT COUNT(*) FROM civicrm_contribution_page WHERE name = 'jumpstart_gift' AND is_active = 1) = 0, NULL, (SELECT COUNT(*) FROM civicrm_event e WHERE e.event_type_id = 7 AND e.title LIKE '%GEMS%' AND e.is_active = 1 AND e.is_public = 1 AND e.is_online_registration = 1 AND e.is_template = 0 AND e.start_date > NOW() AND (e.registration_end_date IS NULL OR e.registration_end_date > NOW()) AND (e.registration_start_date IS NULL OR e.registration_start_date <= NOW()) AND (IFNULL(e.max_participants, 0) = 0 OR e.max_participants > (SELECT COUNT(*) FROM civicrm_participant p JOIN civicrm_participant_status_type st ON st.id = p.status_id AND st.is_counted = 1 WHERE p.event_id = e.id AND p.is_test = 0))))"],
      'gift_card_orders_without_card' => ['requires' => 'makerspace_gift_card', 'sql' => "SELECT COUNT(*) FROM civicrm_contribution c JOIN civicrm_financial_type ft ON ft.id = c.financial_type_id AND ft.name = 'Gift Card' JOIN civicrm_option_value s ON s.value = c.contribution_status_id AND s.name = 'Completed' JOIN civicrm_option_group g ON g.id = s.option_group_id AND g.name = 'contribution_status' WHERE c.is_test = 0 AND c.receive_date < NOW() - INTERVAL 3 HOUR AND NOT EXISTS (SELECT 1 FROM makerspace_gift_card gc WHERE gc.contribution_id = c.id)"],
      'gift_card_codes_on_after_use' => ['requires' => 'makerspace_gift_card', 'sql' => "SELECT COUNT(*) FROM makerspace_gift_card gc JOIN cividiscount_item d ON d.id = gc.discount_id WHERE d.is_active = 1 AND (gc.status IN ('used', 'void') OR gc.balance_cents <= 0)"],
      'civicrm_custom_fields_missing_column' => ['requires' => 'civicrm_custom_field', 'sql' => "SELECT COUNT(*) FROM civicrm_custom_field f JOIN civicrm_custom_group g ON g.id = f.custom_group_id LEFT JOIN information_schema.columns c ON c.table_schema = DATABASE() AND c.table_name = g.table_name AND c.column_name = f.column_name WHERE f.is_active = 1 AND g.is_active = 1 AND c.column_name IS NULL"],
    ];
  }

  /**
   * Runs every probe. A probe that throws reads NULL ("could not read").
   *
   * @return array
   *   [metric => float|null]. Skipped probes are absent.
   */
  public function takeReadings(?array $probes = NULL): array {
    $schema = $this->database->schema();
    $readings = [];
    foreach ($probes ?? $this->probes() as $key => $probe) {
      if (!empty($probe['requires']) && !$schema->tableExists($probe['requires'])) {
        continue;
      }
      try {
        $value = $this->database->query($probe['sql'])->fetchField();
        $readings[$key] = ($value === FALSE || $value === NULL) ? NULL : (float) $value;
      }
      catch (\Throwable $e) {
        $this->logger->error('Early warning probe @key failed: @msg', ['@key' => $key, '@msg' => $e->getMessage()]);
        $readings[$key] = NULL;
      }
    }
    if ($probes === NULL) {
      $readings += $this->updateReadings();
    }
    if (isset($readings['join_form_settled_7d'], $readings['join_form_no_account_7d'])) {
      $readings['join_unaccounted_pct'] = $readings['join_form_settled_7d'] > 0
        ? round(100 * $readings['join_form_no_account_7d'] / $readings['join_form_settled_7d'], 1)
        : 0.0;
    }
    return $readings;
  }

  /**
   * Readings from Drupal's available-updates data (the update module).
   *
   * Uses the stored release data only; it never fetches. Skipped when the
   * update module is off or has no data yet, so no data is not read as 0.
   *
   * @return array
   *   ['contrib_unsupported' => n, 'contrib_security_updates' => n] or [].
   */
  protected function updateReadings(): array {
    if (!\Drupal::moduleHandler()->moduleExists('update')) {
      return [];
    }
    try {
      \Drupal::moduleHandler()->loadInclude('update', 'inc', 'update.compare');
      $available = update_get_available(FALSE);
      if (empty($available)) {
        return [];
      }
      return self::countUpdateStatuses(update_calculate_project_data($available));
    }
    catch (\Throwable $e) {
      $this->logger->error('Early warning update readings failed: @msg', ['@msg' => $e->getMessage()]);
      return ['contrib_unsupported' => NULL, 'contrib_security_updates' => NULL];
    }
  }

  /**
   * Counts projects by the update statuses that need action.
   *
   * @param array $projects
   *   From update_calculate_project_data(): [name => ['status' => int, ...]].
   *
   * @return array
   *   ['contrib_unsupported' => float, 'contrib_security_updates' => float].
   */
  public static function countUpdateStatuses(array $projects): array {
    $unsupported = 0;
    $security = 0;
    foreach ($projects as $project) {
      $status = $project['status'] ?? NULL;
      if ($status === UpdateManagerInterface::NOT_SUPPORTED || $status === UpdateManagerInterface::REVOKED) {
        $unsupported++;
      }
      elseif ($status === UpdateManagerInterface::NOT_SECURE) {
        $security++;
      }
    }
    return [
      'contrib_unsupported' => (float) $unsupported,
      'contrib_security_updates' => (float) $security,
    ];
  }

  /**
   * Which tripwires the readings trip.
   *
   * @return array
   *   [tripwire key => one-line description].
   */
  public static function evaluate(array $readings, ?array $wires = NULL): array {
    $tripped = [];
    foreach ($wires ?? self::TRIPWIRES as $key => $wire) {
      $value = $readings[$key] ?? NULL;
      if ($value === NULL) {
        continue;
      }
      if (isset($wire['guard'])) {
        [$guardKey, $min] = $wire['guard'];
        if (($readings[$guardKey] ?? 0) < $min) {
          continue;
        }
      }
      $trips = $wire['op'] === 'below' ? $value < $wire['value'] : $value > $wire['value'];
      if ($trips) {
        $tripped[$key] = sprintf('%s: %s (%s). Likely: %s', $wire['title'], self::number($value), $wire['normal'], $wire['means']);
      }
    }
    return $tripped;
  }

  /**
   * Decides what to post given what tripped now and what was tripped before.
   *
   * @param array $tripped
   *   From evaluate().
   * @param array $previous
   *   Stored state: [key => ['since' => ts, 'alerted' => ts]].
   * @param int $now
   *   Current timestamp.
   * @param int $repeat
   *   Seconds before a still-tripped wire is posted again.
   *
   * @return array
   *   ['new' => keys, 'repeat' => keys, 'cleared' => keys, 'state' => array].
   */
  public static function plan(array $tripped, array $previous, int $now, int $repeat): array {
    $plan = ['new' => [], 'repeat' => [], 'cleared' => [], 'state' => []];
    foreach (array_keys($tripped) as $key) {
      $before = $previous[$key] ?? NULL;
      if (!is_array($before)) {
        $plan['new'][] = $key;
        $plan['state'][$key] = ['since' => $now, 'alerted' => $now];
      }
      elseif ($now - (int) ($before['alerted'] ?? 0) >= $repeat) {
        $plan['repeat'][] = $key;
        $plan['state'][$key] = ['since' => (int) $before['since'], 'alerted' => $now];
      }
      else {
        $plan['state'][$key] = $before;
      }
    }
    foreach (array_keys($previous) as $key) {
      if (!isset($tripped[$key])) {
        $plan['cleared'][] = $key;
      }
    }
    return $plan;
  }

  /**
   * Builds the Slack text, or NULL when there is nothing worth posting.
   *
   * @param array $result
   *   From run().
   * @param string $mentionGroup
   *   Slack user group ID to mention. Used only when a tripwire has newly
   *   tripped: repeats, clears and heads-ups post without it, so a mention
   *   always means "something just broke".
   */
  public static function formatMessage(array $result, string $mentionGroup = ''): ?string {
    $plan = $result['plan'];
    $sections = [];
    if ($plan['new']) {
      $sections[] = "*Newly tripped*\n" . implode("\n", array_map(static fn ($k) => '• ' . $result['tripped'][$k], $plan['new']));
    }
    if ($plan['repeat']) {
      $sections[] = "*Still tripped*\n" . implode("\n", array_map(static fn ($k) => sprintf('• %s (since %s)', $result['tripped'][$k], date('M j', $plan['state'][$k]['since'])), $plan['repeat']));
    }
    if ($plan['cleared']) {
      $sections[] = "*Cleared*\n" . implode("\n", array_map(static function ($k) use ($result) {
        $title = (self::TRIPWIRES + self::HOURLY_TRIPWIRES)[$k]['title'] ?? $k;
        $value = $result['readings'][$k] ?? NULL;
        return '• ' . $title . ($value === NULL ? '' : ': back to ' . self::number($value));
      }, $plan['cleared']));
    }
    if ($result['notices']) {
      $sections[] = "*Heads-up*\n" . implode("\n", array_map(static fn ($n) => '• ' . $n, $result['notices']));
    }
    if (!$sections) {
      return NULL;
    }
    // Unreadable probes ride along with a real post rather than causing one:
    // a broken query is the weekly sweep's job, not a page.
    if ($result['unreadable']) {
      $sections[] = '_Could not read: ' . implode(', ', $result['unreadable']) . '_';
    }
    $sections[] = '_Readings and history: `drush makerspace-snapshot:early-warning`_';
    $mention = '';
    if ($plan['new'] && $mentionGroup !== '') {
      // U…/W… is a person, S… a user group.
      $mention = (preg_match('/^[UW]/', $mentionGroup) ? '<@' . $mentionGroup . '>' : '<!subteam^' . $mentionGroup . '>') . ' ';
    }
    return $mention . ':rotating_light: *Website early warning — ' . $result['date'] . "*\n" . implode("\n\n", $sections);
  }

  /**
   * Billing plans nobody has seen before.
   *
   * A plan appearing is normal when staff set one up in Chargebee, and a
   * surprise when they did not (2026-10-26: a "yale-assembly" plan arrived and
   * 7 people joined on it within a day; the sweep found it, nothing announced
   * it). The first run seeds the known list silently.
   */
  protected function planNotices(bool $act): array {
    if (!$this->database->schema()->tableExists('taxonomy_term_field_data')) {
      return [];
    }
    $plans = $this->database->query("SELECT tid, name FROM {taxonomy_term_field_data} WHERE vid = 'billing_plan'")->fetchAllKeyed();
    $known = $this->state->get(self::STATE_KNOWN_PLANS);
    if (!is_array($known)) {
      if ($act) {
        $this->state->set(self::STATE_KNOWN_PLANS, array_map('intval', array_keys($plans)));
      }
      return [];
    }
    $notices = [];
    $hasPlanField = $this->database->schema()->tableExists('user__field_user_chargebee_plan');
    foreach ($plans as $tid => $name) {
      if (in_array((int) $tid, $known, TRUE)) {
        continue;
      }
      $count = $hasPlanField ? (int) $this->database->query("SELECT COUNT(*) FROM {user__field_user_chargebee_plan} WHERE field_user_chargebee_plan_value = :name", [':name' => $name])->fetchField() : 0;
      $notices[] = sprintf('New billing plan "%s" appeared from Chargebee (%d %s on it so far). Expected if staff just set it up; otherwise check Chargebee.', $name, $count, $count === 1 ? 'account' : 'accounts');
      $known[] = (int) $tid;
    }
    if ($act && $notices) {
      $this->state->set(self::STATE_KNOWN_PLANS, $known);
    }
    return $notices;
  }

  /**
   * New members whose email cannot receive mail.
   *
   * Each member is checked once. Two signals: CiviCRM has put their primary
   * email on hold (it bounced), or the domain is a near-miss of a big
   * provider (2026-10-23: a paying member joined as …@gamil.com;
   * makerspace_email_guard only suggests, by design, so nothing stopped it).
   * Members created in the last 14 days are looked at; the welcome and
   * orientation emails need a working address in that window.
   */
  protected function memberEmailNotices(bool $act): array {
    $schema = $this->database->schema();
    if (!$schema->tableExists('user__roles')) {
      return [];
    }
    $checked = $this->state->get(self::STATE_CHECKED_MEMBERS, []);
    $checked = is_array($checked) ? $checked : [];
    $now = $this->time->getRequestTime();
    $rows = $this->database->query("SELECT u.uid, u.mail, u.created FROM {users_field_data} u JOIN {user__roles} r ON r.entity_id = u.uid AND r.roles_target_id = 'member' WHERE u.created >= :since", [':since' => $now - 14 * 86400])->fetchAll();
    $civi = $schema->tableExists('civicrm_uf_match') && $schema->tableExists('civicrm_email');

    $notices = [];
    foreach ($rows as $row) {
      $uid = (int) $row->uid;
      if (isset($checked[$uid])) {
        continue;
      }
      // A day's grace: CiviCRM needs a bounce to come back before on_hold
      // means anything, and the contact may not exist yet.
      if ($now - (int) $row->created < 86400) {
        continue;
      }
      $checked[$uid] = $now;
      $mail = (string) $row->mail;
      $problem = NULL;
      if ($civi && $this->database->query("SELECT 1 FROM {civicrm_uf_match} uf JOIN {civicrm_email} e ON e.contact_id = uf.contact_id AND e.is_primary = 1 WHERE uf.uf_id = :uid AND e.on_hold > 0", [':uid' => $uid])->fetchField()) {
        $problem = 'their email bounced and CiviCRM has put it on hold';
      }
      elseif ($this->emailChecker && method_exists($this->emailChecker, 'suggest') && ($suggestion = $this->emailChecker->suggest($mail))) {
        $problem = sprintf('it looks like a typo for %s', $suggestion);
      }
      if ($problem) {
        $notices[] = sprintf('New member uid %d signed up as %s — %s, so welcome and orientation emails will not arrive. Fix it at /user/%d/edit.', $uid, $mail, $problem, $uid);
      }
    }
    if ($act) {
      // Forget members long past the window so the list stays small.
      $checked = array_filter($checked, static fn ($ts) => $ts >= $now - 30 * 86400);
      $this->state->set(self::STATE_CHECKED_MEMBERS, $checked);
    }
    return $notices;
  }

  /**
   * Stores today's readings (a rerun the same day overwrites).
   */
  protected function record(string $date, array $readings, array $tripped, int $now): void {
    if (!$this->database->schema()->tableExists(self::TABLE)) {
      return;
    }
    foreach ($readings as $metric => $value) {
      $this->database->merge(self::TABLE)
        ->keys(['reading_date' => $date, 'metric' => $metric])
        ->fields([
          'value' => $value,
          'tripped' => isset($tripped[$metric]) ? 1 : 0,
          'created' => $now,
        ])
        ->execute();
    }
    $this->database->delete(self::TABLE)
      ->condition('reading_date', date('Y-m-d', $now - self::KEEP_DAYS * 86400), '<')
      ->execute();
  }

  /**
   * Stored readings for one metric set: [date => [metric => value]].
   */
  public function history(array $dates): array {
    if (!$dates || !$this->database->schema()->tableExists(self::TABLE)) {
      return [];
    }
    $out = [];
    $rows = $this->database->select(self::TABLE, 'r')
      ->fields('r', ['reading_date', 'metric', 'value'])
      ->condition('reading_date', $dates, 'IN')
      ->execute();
    foreach ($rows as $row) {
      $out[$row->reading_date][$row->metric] = $row->value === NULL ? NULL : (float) $row->value;
    }
    return $out;
  }

  /**
   * The Slack user or user group to mention when a tripwire newly trips.
   */
  protected function mentionGroup(): string {
    $group = $this->configFactory->get('makerspace_snapshot.settings')->get('early_warning_mention_group');
    return $group === NULL ? self::DEFAULT_MENTION_GROUP : trim((string) $group);
  }

  /**
   * Posts with slack_member_sync's bot token (chat.postMessage).
   *
   * Not slack_connector's incoming webhook: a modern webhook is locked to the
   * one channel it was created for and silently ignores a channel override.
   *
   * Live only, checked explicitly. Test and dev run this same cron against a
   * cloned live database and would post duplicate alerts, and the bot token
   * is NOT blank on test (verified 2026-10-27, despite settings.php's
   * non-live blanking block), so the token cannot be the gate. Readings are
   * still recorded everywhere.
   */
  protected function postToSlack(string $text): void {
    if (getenv('PANTHEON_ENVIRONMENT') !== 'live') {
      $this->logger->info('Early warning: not live, Slack post skipped.');
      return;
    }
    $token = trim((string) $this->configFactory->get('slack_member_sync.settings')->get('bot_token'));
    if ($token === '') {
      $this->logger->error('Early warning: no Slack bot token on live; alert not posted.');
      return;
    }
    $channel = trim((string) $this->configFactory->get('makerspace_snapshot.settings')->get('early_warning_channel')) ?: self::DEFAULT_CHANNEL;
    $payload = [
      'channel' => $channel,
      'text' => $text,
      'unfurl_links' => FALSE,
      'unfurl_media' => FALSE,
    ];
    try {
      $data = $this->slackCall('chat.postMessage', $payload, $token);
      if (($data['error'] ?? '') === 'not_in_channel') {
        $this->slackCall('conversations.join', ['channel' => $channel], $token);
        $data = $this->slackCall('chat.postMessage', $payload, $token);
      }
      if (empty($data['ok'])) {
        $this->logger->error('Early warning Slack post failed: @err', ['@err' => $data['error'] ?? 'unknown']);
      }
    }
    catch (\Throwable $e) {
      $this->logger->error('Early warning Slack post failed: @msg', ['@msg' => $e->getMessage()]);
    }
  }

  /**
   * Calls one Slack Web API method and returns the decoded body.
   */
  protected function slackCall(string $method, array $params, string $token): array {
    $response = $this->httpClient->request('POST', 'https://slack.com/api/' . $method, [
      'headers' => ['Authorization' => 'Bearer ' . $token],
      'json' => $params,
      'timeout' => 10,
    ]);
    return json_decode((string) $response->getBody(), TRUE) ?: [];
  }

  /**
   * Formats a reading without a pointless ".0".
   */
  public static function number(float $value): string {
    return floor($value) == $value ? (string) (int) $value : (string) round($value, 1);
  }

}
