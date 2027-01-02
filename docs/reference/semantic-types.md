---
myst:
  html_meta:
    description: "The semantic types SeedKit recognizes, the column names that select each one, and example values."
---

# Semantic types

A semantic type is SeedKit's name for the kind of data a column holds. SeedKit uses the SQL type, table and column name to choose a generator. A native type like `UUID`, `JSON` or `TIME` takes precedence over a name that would produce an incompatible value. To choose one yourself, set `semantic` in [`seedkit.toml`](/guides/column-generators.md#semantic-types):

```toml
[columns."accounts.employer"]
semantic = "CompanyName"
```

Name matching ignores case and camelCase, so `first_name`, `firstName`, and `FirstName` all match. Some names depend on the table: `name` is a FullName in tables like `users`, `customers`, or `employees`, a CompanyName in `companies` or `vendors`, a ProductName in `products` or `items`, and a Title in `categories`, and `title` in a people table is a JobTitle. Text columns ending in `_id` that match nothing else become ExternalId. Unrecognized text usually gets a short placeholder word. For unrecognized text that must be unique on its own, SeedKit generates a compact key from the seed and row number. It uses digits and lowercase letters and pads the key for supported minimum-length checks. Different seeds can still overlap, especially for short keys. A one-character key can hold 36 such identifiers.

The examples describe the newest generator. [Older lock files](/guides/reproducible-seed-data.md) keep the rules they were made with: `Gender`, `Ssn`, `Iban` and `CreditCardNumber` need `identifiers-v9`, `ProductName` and real city names for a `city` column without a state or postal code need `names-v8`, and locks from SeedKit 2.2.0 and earlier predate `semantics-v5`. Run `seedkit introspect` to see the types your installed version infers.

## Identity

| Type | Column names | Example |
| --- | --- | --- |
| `FirstName` | `first_name`, `given_name`, `fname` | Chaya |
| `MiddleName` | `middle_name`, drawn independently of `first_name` | Alex |
| `LastName` | `last_name`, `family_name`, `surname`, `lname` | Gislason |
| `FullName` | `full_name`, `display_name`, `real_name`, `author_name`, `customer_name` or `name` in a people table | Chaya Gislason |
| `Username` | `username`, `login`, `handle`, `screen_name`, `nickname` | chaya.gislason0 |
| `DisplayName` | | Nicklaus Rutherford |
| `Gender` | `gender`, `sex` | `female`, `male` or `non-binary` |
| `Ssn` | `ssn`, `social_security_number` | 905-50-4267 |

An `Ssn` starts with 900 to 999, the range the US Social Security Administration never assigns, so no generated number belongs to anyone. A column shorter than 11 characters, such as `CHAR(9)`, gets the nine digits without dashes. A `CHECK (gender IN (...))` list or an enum decides the values instead of the three above.

## Contact

| Type | Column names | Example |
| --- | --- | --- |
| `Email` | `email`, `mail`, `email_address`, `work_email`, `customer_email` | chaya.gislason@example.com |
| `Phone` | `phone`, `phone_number`, `telephone`, `mobile`, `mobile_number`, `contact_phone`, `cell`, `fax` | 585.629.9953 x7128 |
| `PhoneCountryCode` | `phone_country_code`, `dial_code`, `calling_code` | +49 |

## Address

| Type | Column names | Example |
| --- | --- | --- |
| `StreetAddress` | `street`, `street_address`, `address`, `address_line_1`, `addr` | 8329 Hill St |
| `AddressLine2` | `address_line_2`, `street_address_2`, `line2` in address or contact tables | Suite 214 |
| `City` | `city`, `town`, `municipality` | Miami |
| `State` | `state`, `province`, `region`, `prefecture` | Florida |
| `ZipCode` | `zip`, `zip_code`, `postal_code`, `post_code` | 33101 |
| `PostalCode` | | 33101 |
| `Country` | `country` | United States |
| `CountryCode` | `country_code`, `country_iso`, `iso_country` | US |
| `Latitude` | `lat`, `latitude` | 39.192275 |
| `Longitude` | `lng`, `lon`, `longitude` | -111.037971 |

Billing and shipping addresses form separate groups. For example, `shipping_city`, `shipping_state` and `shipping_zip_code` share one location. Likewise, `author_name` and `author_email` describe the same person, independently of `customer_name` and `customer_email`. Without a matching prefixed name, a field such as `work_email` uses the row’s `first_name` and `last_name` when available. Extra email addresses for the same person get a tag such as `+2` before the `@`.

SeedKit treats `state` as a status in orders, tasks, jobs, tickets, payments and invoices. For an address in these tables, use `shipping_state` or set `semantic = "State"`.

## Company

| Type | Column names | Example |
| --- | --- | --- |
| `CompanyName` | `company`, `company_name`, `organization`, `org`, `employer` | Windler and Mohr Inc |
| `JobTitle` | `job_title`, `position`, `occupation`, `role_title` | accountant |
| `Department` | `departments.name`, `department`, `dept`, `division`, `team` | Engineering |
| `Industry` | `industry`, `sector` | Retail |

## Projects and teams

SeedKit recognizes `name`, `display_name` and `title` in these tables. It also recognizes the corresponding column names in other tables. Labels use English templates. Unique labels include a numeric suffix derived from the seed and row number when space allows.

| Type | Column names | Example |
| --- | --- | --- |
| `ProjectName` | `projects.name`, `project_name` | Atlas Billing Migration |
| `ProductName` | `products.name`, `items.title`, `product_name`, `item_name` | Compact Steel Lamp |
| `TeamName` | `teams.name`, `team_name` | Search Engineering |
| `WorkspaceName` | `workspaces.name`, `workspace_name` | Harbor Studio |
| `EventName` | `events.name`, `event_name` | Mobile Workshop |
| `PlanName` | `plans.name`, `plan_name` | Pro Monthly |
| `TaskTitle` | `tasks.title`, `tickets.title`, `task_name`, `task_title` | Review the checkout flow |

## Internet

| Type | Column names | Example |
| --- | --- | --- |
| `Url` | `url`, `link`, `href`, `website`, `homepage`, `callback_url`, `webhook_url` | https://example-0.biz |
| `DomainName` | `domain`, `domain_name`, `host`, `hostname` | gmail.com |
| `IpAddress` | `ip`, `ip_address`, `remote_addr`, `client_ip`, or an `inet` column | 78.201.6.190 |
| `MacAddress` | `mac`, `mac_address`, `hw_addr`, or a `macaddr` column | 3F:ED:43:9D:35:2E |
| `UserAgent` | `user_agent`, `ua` | Mozilla/5.0 (Macintosh; Intel Mac OS X 10_9_3) … |
| `Slug` | `slug` | quis-aliquam |

## Content

| Type | Column names | Example |
| --- | --- | --- |
| `Title` | `title`, `subject`, `heading`, `headline` | Rerum expedita est temporibus vitae |
| `Description` | `description`, `desc`, `summary`, `excerpt`, `blurb`, `abstract` | voluptas error veniam et. voluptas nihil … |
| `Bio` | `bio`, `biography`, `about`, `about_me` | et saepe voluptas deleniti. |
| `Paragraph` | `body`, `content`, `text`, `message`, `comment`, `notes` | nesciunt aut deserunt voluptate … |
| `Sentence` | | laborum et explicabo ipsum et doloribus. |
| `HtmlContent` | | `<p>commodi sit sed iste …</p>` |
| `MarkdownContent` | | `# qui excepturi magnam eos` … |

## Media

| Type | Column names | Example |
| --- | --- | --- |
| `ImageUrl` | `image`, `image_url`, `photo`, `picture`, `cover_image`, `logo_url`, `cover_image_url` | https://picsum.photos/seed/0/800/600 |
| `AvatarUrl` | `avatar`, `avatar_url`, `profile_image`, `profile_pic` | https://api.dicebear.com/7.x/avataaars/svg?seed=0 |
| `ThumbnailUrl` | `thumbnail`, `thumb`, `thumbnail_url` | https://picsum.photos/seed/0/200/200 |
| `FileUrl` | `file`, `file_url`, `attachment`, `download_url` | https://cdn.example.com/files/file_0.pdf |
| `FileName` | `file_name`, `filename`, `original_name` | facere_commodi.docx |
| `MimeType` | `mime_type`, `content_type`, `media_type` | image/jpeg |
| `FileSize` | `file_size`, `size_bytes`, `content_length` | 636323 |

## Money

| Type | Column names | Example |
| --- | --- | --- |
| `Price` | `price`, `cost`, `amount`, `total`, `subtotal`, `unit_price`, `msrp` | 378.22 |
| `Amount` | | 180.09 |
| `Currency` | `currency` | JPY |
| `CurrencyCode` | `currency_code`, `currency_iso` | EUR |
| `Percentage` | `percentage`, `percent`, `pct`, `ratio`, `rate`, and names with `percent`, `percentage` or `pct` as a prefix or suffix, such as `percent_off` and `discount_pct` | 14.18 |

### Payment details

| Type | Column names | Example |
| --- | --- | --- |
| `Iban` | `iban`, `iban_number`, `bank_iban` | DE68000000004053005035 |
| `CreditCardNumber` | `credit_card`, `credit_card_number`, `card_number`, `cc_number` | 4000002225242278 |

These are well-formed and deliberately fake. An `Iban` has a valid checksum, and its bank code is one no bank has: `00000000` for the German ones and `TEST` for the British ones. A `CreditCardNumber` is 16 digits on a prefix the card networks publish for testing (`424242`, `400000`, `555555` or `222300`) and passes the Luhn check, so form validation accepts it and no payment processor will charge it. Only text columns get these types: a numeric column keeps numbers.

## Dates and times

| Type | Column names | Example |
| --- | --- | --- |
| `CreatedAt` | `created_at`, `created_on`, `date_created`, `inserted_at` | 2026-10-07 09:12:24 |
| `UpdatedAt` | `updated_at`, `modified_at`, `last_modified`, `changed_at` | 2026-10-08 09:12:24 |
| `DeletedAt` | `deleted_at`, `removed_at` | 2026-10-24 09:12:24 |
| `StartDate` | `start_date`, `starts_on`, `begin_date`, `valid_from` | 2026-12-21 |
| `EndDate` | `end_date`, `ends_on`, `valid_until` | 2027-03-16 |
| `StartTime` | `start_time`, `from_time` | 09:30:00 |
| `EndTime` | `end_time`, `to_time` | 15:45:00 |
| `StartTimestamp` | `start_at`, `starts_at` | 2026-12-21 09:30:00 |
| `EndTimestamp` | `end_at`, `ends_at`, `expires_at` | 2027-03-16 15:45:00 |
| `BirthDate` | `birth_date`, `birthday`, `date_of_birth`, `dob` | 1990-10-13 |
| `Timestamp` | `due_at`, `last_login_at`, `completed_at`, `published_at`, other `timestamp` columns | 2026-10-01 20:12:24 |
| `DateOnly` | `due_date`, `due_on`, `invoice_date`, other `date` columns | 2026-09-09 |
| `TimeOnly` | `event_time`, other `time` columns | 14:28:32 |

MySQL `TIMESTAMP` columns store birthdays at midnight, so the earliest generated birthday is January 2, 1970. Use `DATE` or `DATETIME` for older birthdays.

CreatedAt, UpdatedAt, and DeletedAt in one table are generated in order, as are start and end pairs for dates, times and timestamps. SQLite text fields like `due_date` get dates, while `due_at` gets timestamps. A declared SQL type takes precedence.

For SQLite integer columns classified as CreatedAt, UpdatedAt or DeletedAt, SeedKit writes Unix seconds in UTC. For a different unit, set a numeric `range` or configure explicit values.

## Security

These never contain real secrets.

| Type | Column names | Example |
| --- | --- | --- |
| `PasswordHash` | `password`, `password_hash`, `encrypted_password`, `password_digest` | `$2b$12$auJN46Afv4jXZ3Z8aFYgQs…` |
| `Token` | `token`, `access_token`, `refresh_token`, `session_token` | oA6RhmSxO6AtTuZmXkwVpAHLO03AsYp4 |
| `ApiKey` | `api_key`, `app_key`, `client_key`, `public_key` | 73iK6nY8GLsV1Gw8Hw3ftUqU73UdTjxB |
| `SecretKey` | `secret`, `secret_key`, `client_secret`, `private_key` | WCF3UcWjihV2LXYuYErWRxaozw6RXTkO |

## Identifiers

| Type | Column names | Example |
| --- | --- | --- |
| `Uuid` | `uuid`, `user_uuid`, any native UUID column | b4351b6f-6512-4728-b0e9-6c7a5a79176d |
| `AutoIncrement` | serial and identity keys | left to the database |
| `ExternalId` | `external_id`, `ref`, `reference_id`, or another unmatched text `*_id` | ext_SL73wCUzIPoW |
| `Sku` | `sku`, `product_code`, `item_code`, `part_number` | SKU-000001 |
| `OrderNumber` | `order_number`, `order_no`, `order_ref` | ORD-00000001 |
| `InvoiceNumber` | `invoice_number`, `invoice_no` | INV-00000001 |
| `TrackingNumber` | `tracking_number`, `tracking_code` | TRKMWBSLR5UIZO8VDVU |

## Status and categories

| Type | Column names | Example |
| --- | --- | --- |
| `Status` | `status` | active |
| `OrderStatus` | `orders.state`, `orders.status`, `order_status` | shipped |
| `PaymentStatus` | `invoices.state`, `payments.status`, `payment_status` | paid |
| `TaskStatus` | `tasks.state`, `tickets.status`, `task_status` | in_progress |
| `Role` | `roles.name`, `role`, `user_role`, `account_type` | moderator |
| `Priority` | `priority`, `urgency`, `severity` | high |
| `Category` | `category`, `type`, `kind`, `group`, `class` | eveniet |
| `Tag` | `tag`, `tags`, `label`, `labels` | molestiae |
| `BooleanFlag` | `is_*`, `has_*`, `can_*`, `active`, `verified`, `enabled`, `email_verified`, `published`, or any `boolean` column | true |
| `EnumValue` | an enum column whose name matches nothing more specific | one of the enum's labels |

When a column has an enum type or a `CHECK (... IN (...))` list, values always come from its labels, whatever its semantic type.

## Numbers

| Type | Column names | Example |
| --- | --- | --- |
| `Quantity` | `quantity`, `qty`, `count`, `num` | 78 |
| `Rating` | `rating`, `stars`, `score`, `grade` | 4.6 |
| `Score` | | 59 |
| `Weight` | `weight`, `mass`, and names with `weight` as a prefix or suffix, such as `weight_kg` and `net_weight` | 78.91 |
| `Height` | `height`, `length`, `width`, `depth`, `size` | 167.7 |
| `Age` | `age` | 56 |
| `Salary` | `salary`, names with `salary` as a prefix or suffix such as `base_salary`, `income`, `annual_income`, `compensation` | 73500 |
| `Duration` | `duration`, `elapsed`, `time_spent`, `response_time` | 1849 |
| `SortOrder` | `sort_order`, `display_order`, `seq`, `ordinal`, `index` | 0, 1, 2, … |

These roles apply to numeric columns only. A `Salary` is a round figure between 20,000 and 250,000. A [`Percentage`](#money) also covers `percent`, `percentage` or `pct` as a prefix or suffix, such as `percent_off`, `discount_pct` and `tax_percent`, and stays between 0 and 100.

A value never exceeds what the column holds. A salary in `NUMERIC(7,2)` stays under 100,000, and a price in `NUMERIC(3,1)` stays under 100. When a role doesn't fit the column at all, such as a salary in `NUMERIC(5,2)`, the column gets numbers that do fit. A `CHECK` range narrows the values further. These prefix and suffix names, `Salary`, and the fit to the column's precision need the `identifiers-v9` generator.

## Other data

| Type | Column names | Example |
| --- | --- | --- |
| `JsonData` | any `json` or `jsonb` column | `{"processed": false, "metadata": "O7Wm24Xj"}` |
| `Color` | `color`, `colour` | orange |
| `HexColor` | `hex_color`, `color_hex`, `color_code` | #54addf |
| `Locale` | `locale`, `lang`, `language`, `language_code` | pt_BR |
| `Timezone` | `timezone`, `time_zone`, `tz` | Europe/Berlin |
| `Unknown` | anything else | depends on the column's type |

Types with no column names listed are chosen with `semantic` in `seedkit.toml` or by [`--ai`](/guides/ai-classification.md).
