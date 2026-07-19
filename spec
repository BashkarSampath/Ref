openapi: 3.0.3

info:
  title: ms-ss-raven
  description: >
    Raven calculates estimated replacement cost (ERC) for residential
    properties using spatial comparables resolved through a geographic
    fallback cascade (radius tiers, then FSA, city, and province) over
    historical property valuation data. Used internally for lead
    qualification; ERC estimates are not surfaced directly to customers.
  contact:
    name: Engineering Team
    email: bashkarsampath@gmail.com
  version: 1.0.0
  x-api-id: ae49f2c1-ca5d-47f0-b82b-04985c313813
  x-audience: component-internal

externalDocs:
  description: Confluence
  url: #

servers:
  - url: http://localhost:8080/raven/v1
    description: Local development
  # Add QA / Production entries once real gateway hostnames exist, e.g.:
  # - url: https://<qa-gateway-host>/raven/v1
  #   description: QA
  # - url: https://<prod-gateway-host>/raven/v1
  #   description: Production

security:
  - BearerAuthentication: []

tags:
  - name: ERC Calculation
    description: Estimated replacement cost calculation for lead qualification.
  - name: Nearby Searches
    description: Spatial comparable-property lookups by postal code radius.
  - name: Diagnostics
    description: >
      Debug and connectivity-test endpoints. Not part of the stable business
      contract — safe to ignore for integration purposes.
  - name: Events
    description: Inbound event ingestion from GCS via EventArc.
  - name: Ingestion Administration
    description: Manual controls over the weekly SDP ingestion pipeline.
  - name: Postal History Management
    description: >
      Maintenance operations for the DMTI-derived postal code history
      dataset (postal_area_point_history).
  - name: Pipeline Lock Management
    description: >
      Distributed lock coordinating exclusive access to ingestion and
      postal-history maintenance operations.
  - name: Accuracy
    description: Model validation exports for offline holdout analysis.
  - name: Health
    description: Service liveness.

paths:

  # ---------------------------------------------------------------------
  # ERC Calculation
  # ---------------------------------------------------------------------

  /erc-calculations:
    post:
      tags:
        - ERC Calculation
      summary: Calculate estimated replacement cost
      description: >
        Calculates ERC for the given property using spatial comparables.
        Resolves comparables through a fallback cascade — 1200m radius,
        then 2400m, then FSA, city, and province — selecting the first
        tier with a sufficient sample size. `fallbackLevel` in the
        response indicates which tier was used.
      operationId: calculateErc
      parameters:
        - $ref: '#/components/parameters/RequestId'
      requestBody:
        required: true
        content:
          application/json:
            schema:
              $ref: '#/components/schemas/Property'
            examples:
              detachedBungalow:
                summary: Detached one-storey property
                value:
                  address: 748 COBBLERS CRT
                  city: PICKERING
                  province: 'ON'
                  postalCode: L1V2Z3
                  yearBuilt: 1978
                  squareFootage: 1400
                  styleType: DETACHED
                  stories: ONE
                  finishedBasement: true
                  foundation: SLAB_ON_GRADE
                  exteriorWallType: BRICK
      responses:
        '200':
          description: ERC calculated successfully
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/ErcCalculationResult'
              examples:
                fsaFallback:
                  summary: Resolved at the FSA fallback tier
                  value:
                    erc:
                      amount: 412500.00
                      currency: CAD
                    baseCpsf:
                      amount: 294.64
                      currency: CAD
                    sampleSize: 37
                    candidateCountBeforeTrim: 52
                    candidateCountAfterTrim: 37
                    confidenceFlag: MEDIUM
                    fallbackLevel: 3
        '400':
          $ref: '#/components/responses/BadRequest'
        '401':
          $ref: '#/components/responses/Unauthorized'
        '500':
          $ref: '#/components/responses/InternalError'
      security:
        - oauth2Profiles:
            - system-resources/outbound-leads-collector

  # ---------------------------------------------------------------------
  # Nearby Searches
  # ---------------------------------------------------------------------

  /comparables/nearby:
    post:
      tags:
        - Nearby Searches
      summary: Find comparable properties near a postal code
      description: >
        Returns residential properties within the given radius of a postal
        code's centroid, each annotated with distance from the search
        origin, deduplicated to the latest valuation per address. Cursor
        paginated — pass the previous response's nextCursor to continue.
      operationId: findNearbyComparables
      requestBody:
        required: true
        content:
          application/json:
            schema:
              $ref: '#/components/schemas/NearbyComparablesRequest'
            examples:
              default:
                value:
                  postalCode: L1V2Z3
                  radiusMetres: 1200
                  valuationAsOfYear: 2025
                  limit: 50
      responses:
        '200':
          description: Comparable properties found
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/ComparableSearchResponse'
        '400':
          $ref: '#/components/responses/BadRequest'
        '500':
          $ref: '#/components/responses/InternalError'

  # ---------------------------------------------------------------------
  # Diagnostics (debug / connectivity-test only — not a stable contract)
  # ---------------------------------------------------------------------

  /diagnostics/fallback-trace:
    post:
      tags:
        - Diagnostics
      summary: Trace ERC results across every fallback tier
      description: >
        Debug variant of /erc-calculations. Runs the same property through
        every fallback tier and returns a result per tier, instead of
        stopping at the first tier with sufficient sample size. Intended
        for offline model validation, not production traffic.
      operationId: traceFallbackCascade
      x-internal: true
      requestBody:
        required: true
        content:
          application/json:
            schema:
              $ref: '#/components/schemas/Property'
      responses:
        '200':
          description: OK
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/FallbackTraceResponse'

  /diagnostics/events/dummy:
    post:
      tags:
        - Diagnostics
      summary: No-op event ingestion for verifying event wiring
      description: >
        Accepts and echoes an arbitrary payload without side effects.
        Used to confirm EventArc/GCS event delivery is reaching the
        service before wiring up real event handling.
      operationId: ingestDummyEvent
      x-internal: true
      requestBody:
        required: true
        content:
          application/json:
            schema:
              type: string
      responses:
        '200':
          description: OK
          content:
            application/json:
              schema:
                type: string

  # ---------------------------------------------------------------------
  # Events
  # ---------------------------------------------------------------------

  /events/cloud-audit-logs:
    post:
      tags:
        - Events
      summary: Receive a GCS object-create audit log event
      description: >
        Webhook target for EventArc, triggered on new SDP file drops in
        the source GCS bucket. Mirrors Google's Cloud Audit Log schema
        for storage.objects.create events.
      operationId: processCloudAuditLogEvent
      parameters:
        - $ref: '#/components/parameters/CloudEventId'
        - $ref: '#/components/parameters/CloudEventType'
        - $ref: '#/components/parameters/CloudEventTime'
        - $ref: '#/components/parameters/CloudEventMethodName'
        - $ref: '#/components/parameters/CloudEventResourceName'
      requestBody:
        required: true
        content:
          application/json:
            schema:
              $ref: '#/components/schemas/CloudAuditEventRequest'
      responses:
        '200':
          description: Event accepted
        '500':
          $ref: '#/components/responses/InternalError'

  # ---------------------------------------------------------------------
  # Ingestion Administration
  # ---------------------------------------------------------------------

  /admin/ingestion/trigger:
    post:
      tags:
        - Ingestion Administration
      summary: Manually trigger the ingestion pipeline
      description: >
        Runs ingestion for the current pending file drop outside the
        normal EventArc-triggered schedule. Requires the pipeline lock;
        fails if another ingestion or postal-history operation holds it.
      operationId: triggerIngestion
      parameters:
        - $ref: '#/components/parameters/CloudEventId'
      responses:
        '200':
          description: Ingestion completed
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/IngestionResult'
        '401':
          $ref: '#/components/responses/Unauthorized'
        '500':
          $ref: '#/components/responses/InternalError'
      security:
        - oauth2Profiles:
            - raven.admin

  /admin/ingestion/reset:
    post:
      tags:
        - Ingestion Administration
      summary: Reset ingestion state for a specific object
      description: Clears retry/lock state for the named bucket object so it can be re-ingested.
      operationId: resetIngestion
      parameters:
        - $ref: '#/components/parameters/CloudEventId'
      requestBody:
        content:
          application/json:
            schema:
              $ref: '#/components/schemas/ResetRequest'
      responses:
        '200':
          description: Reset successful
        '400':
          $ref: '#/components/responses/BadRequest'
        '401':
          $ref: '#/components/responses/Unauthorized'
        '500':
          $ref: '#/components/responses/InternalError'
      security:
        - oauth2Profiles:
            - raven.admin

  /admin/ingestion/reset/force:
    post:
      tags:
        - Ingestion Administration
      summary: Force reset ingestion state, bypassing lock checks
      description: >
        Same as reset, but proceeds even if the pipeline lock is held by
        another owner. Use only when the lock is known to be stale.
      operationId: forceResetIngestion
      parameters:
        - $ref: '#/components/parameters/CloudEventId'
      responses:
        '200':
          description: Force reset successful
        '401':
          $ref: '#/components/responses/Unauthorized'
        '500':
          $ref: '#/components/responses/InternalError'
      security:
        - oauth2Profiles:
            - raven.admin

  /admin/ingestion/dismiss:
    post:
      tags:
        - Ingestion Administration
      summary: Dismiss a stuck ingestion event
      description: Marks an ingestion event ADMIN_DISMISSED so it stops being retried.
      operationId: dismissIngestionEvent
      parameters:
        - $ref: '#/components/parameters/CloudEventId'
      responses:
        '200':
          description: Event dismissed
        '401':
          $ref: '#/components/responses/Unauthorized'
        '500':
          $ref: '#/components/responses/InternalError'
      security:
        - oauth2Profiles:
            - raven.admin

  /admin/ingestion/dismiss/force:
    post:
      tags:
        - Ingestion Administration
      summary: Force dismiss an ingestion event, bypassing lock checks
      operationId: forceDismissIngestionEvent
      parameters:
        - $ref: '#/components/parameters/CloudEventId'
      responses:
        '200':
          description: Event force dismissed
        '401':
          $ref: '#/components/responses/Unauthorized'
        '500':
          $ref: '#/components/responses/InternalError'
      security:
        - oauth2Profiles:
            - raven.admin

  # ---------------------------------------------------------------------
  # Postal History Management
  # ---------------------------------------------------------------------

  /admin/postal-history/staging/rebuild:
    post:
      tags:
        - Postal History Management
      summary: Rebuild postal history staging tables
      description: Reconciles all configured DMTI UEP vintages into a fresh staging table.
      operationId: rebuildPostalHistoryStaging
      responses:
        '200':
          description: Rebuild successful
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/PostalHistoryStagingBuildResponse'
        '401':
          $ref: '#/components/responses/Unauthorized'
        '500':
          $ref: '#/components/responses/InternalError'
      security:
        - oauth2Profiles:
            - raven.admin

  /admin/postal-history/swap:
    post:
      tags:
        - Postal History Management
      summary: Promote staging postal history to live
      description: Atomically renames the verified staging table into place as the live table.
      operationId: swapPostalHistoryTables
      responses:
        '200':
          description: Tables swapped
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/PostalHistorySwapResponse'
        '401':
          $ref: '#/components/responses/Unauthorized'
        '500':
          $ref: '#/components/responses/InternalError'
      security:
        - oauth2Profiles:
            - raven.admin

  /admin/postal-history/verify:
    get:
      tags:
        - Postal History Management
      summary: Compare row counts across live, backup, and staging tables
      operationId: verifyPostalHistory
      responses:
        '200':
          description: Verification details
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/PostalHistoryVerifyResponse'
        '500':
          $ref: '#/components/responses/InternalError'

  /admin/postal-history:
    delete:
      tags:
        - Postal History Management
      summary: Remove obsolete postal history tables
      description: Drops backup/staging postal history tables left over from prior swaps.
      operationId: cleanupPostalHistory
      responses:
        '200':
          description: Cleanup completed
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/PostalHistoryCleanupResponse'
        '401':
          $ref: '#/components/responses/Unauthorized'
        '500':
          $ref: '#/components/responses/InternalError'
      security:
        - oauth2Profiles:
            - raven.admin

  # ---------------------------------------------------------------------
  # Pipeline Lock Management
  # ---------------------------------------------------------------------

  /admin/lock:
    get:
      tags:
        - Pipeline Lock Management
      summary: Get current pipeline lock status
      description: >
        Read-only; no elevated scope required so any authenticated caller
        can check lock state before deciding whether to proceed.
      operationId: getLockStatus
      responses:
        '200':
          description: OK
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/PipelineLockStatus'

  /admin/lock/acquire:
    post:
      tags:
        - Pipeline Lock Management
      summary: Acquire the pipeline lock
      operationId: acquireLock
      parameters:
        - $ref: '#/components/parameters/OwnerIdOptional'
      responses:
        '200':
          description: Lock acquired
        '401':
          $ref: '#/components/responses/Unauthorized'
        '500':
          $ref: '#/components/responses/InternalError'
      security:
        - oauth2Profiles:
            - raven.admin

  /admin/lock/acquire/force:
    post:
      tags:
        - Pipeline Lock Management
      summary: Force acquire the pipeline lock, bypassing existing ownership
      operationId: forceAcquireLock
      parameters:
        - $ref: '#/components/parameters/OwnerIdOptional'
      responses:
        '200':
          description: Lock acquired
        '401':
          $ref: '#/components/responses/Unauthorized'
        '500':
          $ref: '#/components/responses/InternalError'
      security:
        - oauth2Profiles:
            - raven.admin

  /admin/lock/release:
    post:
      tags:
        - Pipeline Lock Management
      summary: Release the pipeline lock
      operationId: releaseLock
      parameters:
        - $ref: '#/components/parameters/OwnerIdRequired'
      responses:
        '200':
          description: Lock released
        '401':
          $ref: '#/components/responses/Unauthorized'
        '500':
          $ref: '#/components/responses/InternalError'
      security:
        - oauth2Profiles:
            - raven.admin

  /admin/lock/release/force:
    post:
      tags:
        - Pipeline Lock Management
      summary: Force release the pipeline lock regardless of owner
      operationId: forceReleaseLock
      responses:
        '200':
          description: Lock released
        '401':
          $ref: '#/components/responses/Unauthorized'
        '500':
          $ref: '#/components/responses/InternalError'
      security:
        - oauth2Profiles:
            - raven.admin

  /admin/lock/heartbeat:
    post:
      tags:
        - Pipeline Lock Management
      summary: Refresh the pipeline lock heartbeat
      description: >
        Called periodically by the current lock owner. No elevated scope
        required — only the caller who already holds ownerId can
        meaningfully extend it.
      operationId: heartbeatLock
      parameters:
        - $ref: '#/components/parameters/OwnerIdRequired'
      responses:
        '200':
          description: Heartbeat updated
        '500':
          $ref: '#/components/responses/InternalError'

  /admin/lock/reset-stale:
    post:
      tags:
        - Pipeline Lock Management
      summary: Reset the lock if it is held past the staleness threshold
      operationId: resetStaleLock
      responses:
        '200':
          description: OK
        '401':
          $ref: '#/components/responses/Unauthorized'
        '500':
          $ref: '#/components/responses/InternalError'
      security:
        - oauth2Profiles:
            - raven.admin

  /admin/lock/reset-stale/force:
    post:
      tags:
        - Pipeline Lock Management
      summary: Force reset the lock regardless of staleness
      operationId: forceResetStaleLock
      responses:
        '200':
          description: OK
        '401':
          $ref: '#/components/responses/Unauthorized'
        '500':
          $ref: '#/components/responses/InternalError'
      security:
        - oauth2Profiles:
            - raven.admin

  # ---------------------------------------------------------------------
  # Accuracy
  # ---------------------------------------------------------------------

  /accuracy/holdout-export:
    get:
      tags:
        - Accuracy
      summary: Export the current holdout validation set as CSV
      operationId: exportHoldoutCsv
      responses:
        '200':
          description: OK
          content:
            text/csv:
              schema:
                type: string
                format: byte

  # ---------------------------------------------------------------------
  # Health
  # ---------------------------------------------------------------------

  /health:
    get:
      tags:
        - Health
      summary: Liveness/readiness check
      operationId: getHealth
      responses:
        '200':
          description: OK
          content:
            application/json:
              schema:
                type: string

components:

  parameters:

    RequestId:
      name: Request-ID
      in: header
      description: Must be a valid UUID
      required: true
      schema:
        type: string
        format: uuid
      example: 0773f897-2a9c-4c30-a9d2-82a56b2599c0

    OwnerIdRequired:
      name: ownerId
      in: query
      required: true
      schema:
        type: string

    OwnerIdOptional:
      name: ownerId
      in: query
      required: false
      schema:
        type: string
        default: ADMIN

    CloudEventId:
      name: ce-id
      in: header
      description: CloudEvents unique event identifier
      required: true
      schema:
        type: string
      example: projects/dp-dev-derived-ea49/logs/cloudaudit.googleapis.com%2Fdata_accessi2w8d2e4mgx21782846692201130

    CloudEventType:
      name: ce-type
      in: header
      description: CloudEvents event type
      required: true
      schema:
        type: string
      example: google.cloud.audit.log.v1.written

    CloudEventTime:
      name: ce-time
      in: header
      description: CloudEvents event timestamp
      required: true
      schema:
        type: string
      example: "2026-06-30T19:11:32.866413936Z"

    CloudEventMethodName:
      name: ce-methodname
      in: header
      description: Audit log method name
      required: true
      schema:
        type: string
      example: storage.objects.create

    CloudEventResourceName:
      name: ce-resourcename
      in: header
      description: Audit log resource name
      required: true
      schema:
        type: string
      example: projects/_/buckets/dp-dev-derived-gcs-pi-ts-sandbox/objects/eventarc-enabled/dummy-4.txt

  responses:

    BadRequest:
      description: Bad Request
      content:
        application/problem+json:
          schema:
            $ref: '#/components/schemas/ApiError'

    Unauthorized:
      description: Unauthorized
      content:
        application/problem+json:
          schema:
            $ref: '#/components/schemas/ApiError'

    InternalError:
      description: Internal Server Error
      content:
        application/problem+json:
          schema:
            $ref: '#/components/schemas/ApiError'

  schemas:

    Property:
      type: object
      description: A residential property description used as ERC calculation input.
      required:
        - address
        - city
        - postalCode
        - province
        - squareFootage
        - stories
        - styleType
        - yearBuilt
      properties:
        address:
          type: string
          example: 748 COBBLERS CRT
        city:
          type: string
          example: PICKERING
        province:
          type: string
          example: 'ON'
          enum:
            - BC
            - AB
            - SK
            - MB
            - 'ON'
            - QC
            - NB
            - NS
            - NL
            - PE
            - NU
            - NT
            - YT
        postalCode:
          type: string
          pattern: "^[A-Za-z]\\d[A-Za-z]\\d[A-Za-z]\\d$"
          description: No spaces accepted.
          example: L1V2Z3
        yearBuilt:
          type: integer
          format: int32
          minimum: 1750
          maximum: 2100
          example: 1978
        squareFootage:
          type: integer
          format: int32
          minimum: 1
          example: 1400
        styleType:
          type: string
          example: DETACHED
          enum:
            - UNKNOWN
            - DETACHED
            - END_ROW
            - IN_ROW
            - SEMI_DETACHED
            - DUPLEX
            - TRIPLEX
            - FOURPLEX
            - FIVEPLEX
            - SIXPLEX
        stories:
          type: string
          example: ONE
          enum:
            - UNKNOWN
            - ONE
            - ONE_HALF
            - TWO
            - TWO_HALF
            - THREE
            - THREE_HALF
            - FOUR
            - BI_LEVEL
            - TRI_LEVEL
        finishedBasement:
          type: boolean
          description: >
            Whether the property has a finished basement. Plain boolean by
            design — the caller describes their own property and always
            knows this, unlike historical comparable data where it's
            frequently unrecorded.
          example: true
        foundation:
          type: string
          enum:
            - UNKNOWN
            - BASEMENT
            - CRAWLSPACE
            - PIER
            - SLAB_ON_GRADE
            - WALKOUT_BASEMENT
        exteriorWallType:
          type: string
          enum:
            - UNKNOWN
            - BRICK
            - BRICK_VENEER
            - CONCRETE
            - FIBERBOARD
            - LOGS
            - STONE
            - STONE_VENEER
            - STUCCO
            - VINYL_SIDING
            - WOOD_SIDING

    FallbackTraceResponse:
      type: object
      description: Debug output showing ERC results at every fallback tier for one property.
      properties:
        runId:
          type: string
          format: uuid
        postalCode:
          type: string
        results:
          type: array
          items:
            $ref: '#/components/schemas/ErcCalculationResult'

    ErcCalculationResult:
      type: object
      properties:
        erc:
          $ref: '#/components/schemas/Money'
        baseCpsf:
          allOf:
            - $ref: '#/components/schemas/Money'
          description: Construction cost per square foot before adjustments (rate, not a total).
        sampleSize:
          type: integer
          format: int32
          description: Number of comparable properties used, after trimming.
        candidateCountBeforeTrim:
          type: integer
          format: int32
        candidateCountAfterTrim:
          type: integer
          format: int32
        confidenceFlag:
          type: string
          description: Qualitative confidence in the estimate (e.g. HIGH, MEDIUM, LOW).
        fallbackLevel:
          type: integer
          format: int32
          description: >
            Which fallback tier resolved this estimate: 1 = 1200m radius,
            2 = 2400m radius, 3 = FSA, 4 = city, 5 = province.

    NearbyComparablesRequest:
      type: object
      properties:
        postalCode:
          type: string
          description: The postal code to search around.
          example: L1V2Z3
        radiusMetres:
          type: number
          format: double
          minimum: 0
          description: The radius in metres to search within.
          example: 1000
        valuationAsOfYear:
          type: integer
          format: int32
          description: Only include valuations from this year onward.
          example: 2025
        limit:
          type: integer
          format: int32
          minimum: 1
          maximum: 200
          default: 50
          description: Maximum number of results to return in one page.
        cursor:
          type: string
          nullable: true
          description: >
            Opaque pagination cursor from a previous response's nextCursor.
            Omit for the first page.

    ComparableSearchResponse:
      type: object
      description: A page of comparable properties.
      properties:
        items:
          type: array
          items:
            $ref: '#/components/schemas/ComparableProperty'
        nextCursor:
          type: string
          nullable: true
          description: Pass to the next request to continue paging. Null when no further results exist.

    ComparableProperty:
      type: object
      description: >
        A comparable residential property returned by the nearby-search,
        deduplicated to the latest valuation per address and annotated
        with distance from the search origin.
      properties:
        addressLine:
          type: string
        city:
          type: string
        province:
          type: string
        postalCode:
          type: string
        yearBuilt:
          type: integer
          format: int32
        squareFootage:
          type: integer
          format: int32
        foundationType:
          type: string
          description: Open-ended — source data (DMTI/iClarify) may introduce new values over time.
          x-extensible-enum: [UNKNOWN, BASEMENT, CRAWLSPACE, PIER, SLAB_ON_GRADE, WALKOUT_BASEMENT]
        architecturalStyleType:
          type: string
          x-extensible-enum: [UNKNOWN, DETACHED, END_ROW, IN_ROW, SEMI_DETACHED, DUPLEX, TRIPLEX, FOURPLEX, FIVEPLEX, SIXPLEX]
        storeyCount:
          type: string
          x-extensible-enum: [UNKNOWN, ONE, ONE_HALF, TWO, TWO_HALF, THREE, THREE_HALF, FOUR, BI_LEVEL, TRI_LEVEL]
        kitchenCount:
          type: string
          x-extensible-enum: [UNKNOWN, ONE, TWO, THREE, MORE]
        bathroomCount:
          type: string
          x-extensible-enum: [UNKNOWN, ONE, ONE_HALF, TWO, TWO_HALF, THREE, THREE_HALF, FOUR, FOUR_HALF, MORE]
        exteriorWallType:
          type: string
          x-extensible-enum: [UNKNOWN, BRICK, BRICK_VENEER, CONCRETE, FIBERBOARD, LOGS, STONE, STONE_VENEER, STUCCO, VINYL_SIDING, WOOD_SIDING]
        roofType:
          type: string
          x-extensible-enum: [UNKNOWN, ASPHALT, CLAY_TILE, CONCRETE, COPPER, RUBBER, SLATE_TILE, STEEL, TAR_AND_GRAVEL, TIN, WOOD_SHINGLES]
        finishedBasement:
          type: string
          description: Tri-state (BooleanWithUnknownType) — historical data frequently lacks this.
          x-extensible-enum: ['TRUE', 'FALSE', 'UNKNOWN']
        garageType:
          type: string
          x-extensible-enum: [UNKNOWN, NONE, ATTACHED_GARAGE, BUILT_IN_GARAGE, BASEMENT_GARAGE, DETACHED_GARAGE]
        garageNumberOfCars:
          type: string
          x-extensible-enum: [UNKNOWN, ZERO, ONE, TWO, THREE]
        primaryHeatingType:
          type: string
          x-extensible-enum: [GEOTHERMAL, RADIANT, ELECTRIC, NATURAL_GAS_FORCED_AIR, OIL, WATER, WOOD, NONE, UNKNOWN]
        auxiliaryHeatingType:
          type: string
          x-extensible-enum: [FIREPLACE, WOODSTOVE, WOOD_FURNACE, PELLET_STOVE, ELECTRIC, NONE, UNKNOWN]
        plumbingType:
          type: string
          x-extensible-enum: [COPPER, GALVANIZED, IRON, PVC, ABS, PEX, UNKNOWN]
        commercialIndicator:
          type: string
          description: Tri-state (BooleanWithUnknownType), not a numeric ratio.
          x-extensible-enum: ['TRUE', 'FALSE', 'UNKNOWN']
        outbuildingPresent:
          type: string
          description: Tri-state (BooleanWithUnknownType).
          x-extensible-enum: ['TRUE', 'FALSE', 'UNKNOWN']
        swimmingPoolType:
          type: string
          x-extensible-enum: [UNKNOWN, NONE, INGROUND_CONCRETE, INGROUND_FIBRE_GLASS, INGROUND_VINYL, ABOVE_GROUND, ABOVE_GROUND_FIBRE_GLASS]
        costPerSquareFoot:
          allOf:
            - $ref: '#/components/schemas/Money'
          description: Rate, not a total amount.
        replacementCost:
          $ref: '#/components/schemas/Money'
        longitude:
          type: number
          format: double
        latitude:
          type: number
          format: double
        valuationAsOf:
          type: string
          format: date-time
          description: LocalDateTime, no timezone offset.
        distanceMetres:
          type: number
          format: double
          description: Distance from the search origin postal code.

    CloudAuditEventRequest:
      type: object
      description: Mirrors Google Cloud Audit Log's LogEntryData schema. Field names are GCP's, not Raven's.
      properties:
        timestamp:
          type: string
        severity:
          type: string
        insertId:
          type: string
        logName:
          type: string
        receiveTimestamp:
          type: string
        protoPayload:
          $ref: '#/components/schemas/ProtoPayload'
        resource:
          $ref: '#/components/schemas/Resource'

    ProtoPayload:
      type: object
      properties:
        authenticationInfo:
          $ref: '#/components/schemas/AuthenticationInfo'
        requestMetadata:
          $ref: '#/components/schemas/RequestMetadata'
        serviceName:
          type: string
        methodName:
          type: string
        resourceName:
          type: string
        authorizationInfo:
          type: array
          items:
            $ref: '#/components/schemas/AuthorizationInfo'
        resourceLocation:
          $ref: '#/components/schemas/ResourceLocation'

    RequestMetadata:
      type: object
      properties:
        callerIp:
          type: string
        callerSuppliedUserAgent:
          type: string

    AuthenticationInfo:
      type: object
      properties:
        principalEmail:
          type: string

    AuthorizationInfo:
      type: object
      properties:
        resource:
          type: string
        permission:
          type: string
        granted:
          type: boolean

    Resource:
      type: object
      properties:
        type:
          type: string
        labels:
          type: object
          additionalProperties:
            type: string

    ResourceLocation:
      type: object
      properties:
        currentLocations:
          type: array
          items:
            type: string

    Money:
      type: object
      description: >
        A monetary amount with its currency. Treated as a closed type —
        never extended with sibling amount fields (e.g. discounted_amount);
        use composition instead.
      required:
        - amount
        - currency
      properties:
        amount:
          type: number
          format: decimal
          description: >
            Integer part is the major unit, fractional part the minor unit.
            Must be handled as BigDecimal, never float/double, to avoid
            precision loss.
          example: 412500.00
        currency:
          type: string
          format: iso-4217
          description: 3-letter ISO 4217 currency code.
          example: CAD

    ApiError:
      type: object
      description: Standard API error response.
      properties:
        code:
          type: string
          description: >
            Application-specific error code. Backing Java enum must
            serialize via @JsonValue (or override toString()) to emit
            this bare code.
          example: LEAD_NOT_FOUND
          enum:
            - UNEXPECTED_ERROR
            - INVALID_PARAMETERS
            - UNAUTHORIZED
            - LEAD_NOT_FOUND
        message:
          type: string
          description: Human-readable error message.
          example: The provided leadId does not exist.
        metadata:
          $ref: '#/components/schemas/ErrorMetadata'

    ErrorMetadata:
      type: object
      properties:
        path:
          type: string
          description: API endpoint path that was called.
        timestamp:
          type: string
          format: date-time
          description: Timestamp when the response was generated, ISO 8601 UTC.
          example: "2025-05-21T12:00:00Z"
        requestId:
          type: string
          description: Request-ID header value, echoed back for tracing.
          example: 123e4567-e89b-12d3-a456-426614174000
        traceId:
          type: string
          description: Distributed tracing ID across services.
        status:
          type: integer
          format: int32

    IngestionResult:
      type: object
      properties:
        totalRowsRead:
          type: integer
          format: int32
        totalRowsInserted:
          type: integer
          format: int32
        totalRowsOrphaned:
          type: integer
          format: int32
        totalRowsFailed:
          type: integer
          format: int32
        errorMessage:
          type: string
          nullable: true

    ResetRequest:
      type: object
      properties:
        bucket:
          type: string
        objectName:
          type: string

    PostalHistorySwapResponse:
      type: object
      properties:
        status:
          type: string
        message:
          type: string

    PostalHistoryStagingBuildResponse:
      type: object
      properties:
        rowCount:
          type: integer
          format: int32
        vintageTableOrder:
          type: array
          items:
            type: string
          description: DMTI vintage labels in the order they were reconciled.

    PostalHistoryVerifyResponse:
      type: object
      properties:
        liveCount:
          type: integer
          format: int64
        backupCount:
          type: integer
          format: int64
        stagingCount:
          type: integer
          format: int64

    PostalHistoryCleanupResponse:
      type: object
      properties:
        status:
          type: string
        tableName:
          type: string

    PipelineLockStatus:
      type: object
      properties:
        status:
          type: string
        ownerId:
          type: string
          nullable: true
        heartbeatAt:
          type: string
          format: date-time
          nullable: true

  securitySchemes:

    BearerAuthentication:
      type: http
      scheme: bearer
      bearerFormat: JWT

    oauth2Profiles:
      type: oauth2
      flows:
        clientCredentials:
          tokenUrl: https://auth.bashkar.com/oauth/token
          scopes:
            system-resources/outbound-leads-collector: Consumer access for ERC calculation
            raven.admin: Administrative and pipeline operations
