CREATE TABLE "inbox" (
	"event_id" uuid PRIMARY KEY NOT NULL,
	"event_type" text NOT NULL,
	"at" timestamp with time zone DEFAULT now() NOT NULL
);
--> statement-breakpoint
CREATE TABLE "profiles" (
	"person_id" uuid PRIMARY KEY NOT NULL,
	"full_name" text,
	"age" integer,
	"gender" text,
	"has_job" boolean,
	"position" text,
	"salary" integer,
	"card_number" text,
	"card_reject_reason" text,
	"updated_at" timestamp with time zone DEFAULT now() NOT NULL
);
