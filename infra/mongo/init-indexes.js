// Idempotent MongoDB index initialization for roadside_ops database.
// Safe to re-run at any time (NFR-2).

const dbName = process.env.MONGO_DATABASE || "roadside_ops";
const appDb = db.getSiblingDB(dbName);

print(`[mongo-indexes] Applying indexes to database '${dbName}'...`);

// 1. classes
appDb.classes.createIndex({ class_id: 1 }, { unique: true, name: "ux_classes_class_id" });
appDb.classes.createIndex({ parent_class_id: 1 }, { name: "ix_classes_parent_class_id" });

// 2. parts
appDb.parts.createIndex({ part_id: 1 }, { unique: true, name: "ux_parts_part_id" });
appDb.parts.createIndex({ sku: 1 }, { unique: true, name: "ux_parts_sku" });
appDb.parts.createIndex({ class_id: 1, brand: 1 }, { name: "ix_parts_class_brand" });
appDb.parts.createIndex({ stock_qty: 1, updated_at: -1 }, { name: "ix_parts_stock_updated" });

// 3. drivers
appDb.drivers.createIndex({ driver_id: 1 }, { unique: true, name: "ux_drivers_driver_id" });
appDb.drivers.createIndex({ status: 1, rating: -1 }, { name: "ix_drivers_status_rating" });
appDb.drivers.createIndex({ current_location: "2dsphere" }, { name: "ix_drivers_location_2dsphere" });

// 4. service_requests
appDb.service_requests.createIndex({ request_id: 1 }, { unique: true, name: "ux_requests_request_id" });
appDb.service_requests.createIndex({ status: 1, created_at: -1 }, { name: "ix_requests_status_created" });
appDb.service_requests.createIndex({ driver_id: 1, created_at: -1 }, { name: "ix_requests_driver_created" });
appDb.service_requests.createIndex({ issue_type: 1, created_at: -1 }, { name: "ix_requests_issue_created" });
appDb.service_requests.createIndex({ location: "2dsphere" }, { name: "ix_requests_location_2dsphere" });

// 5. search_events
appDb.search_events.createIndex({ event_id: 1 }, { unique: true, name: "ux_search_events_event_id" });
appDb.search_events.createIndex({ part_id: 1, created_at: -1 }, { name: "ix_search_events_part_created" });
appDb.search_events.createIndex({ class_id: 1, created_at: -1 }, { name: "ix_search_events_class_created" });
appDb.search_events.createIndex({ created_at: -1 }, { name: "ix_search_events_created_at" });

print("[mongo-indexes] Index verification complete.");
