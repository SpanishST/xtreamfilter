"""Category API routes."""
from __future__ import annotations

import asyncio
import uuid

from fastapi import APIRouter, Depends, Query, Request
from fastapi.responses import JSONResponse

from app.clock import now_iso
from app.config_changes import differences
from app.dependencies import get_cache_service, get_category_service
from app.journal import journal
from app.services.cache_service import CacheService
from app.services.category_service import CategoryService

router = APIRouter(prefix="/api/categories", tags=["categories"])


@router.get("")
async def get_categories(cat_svc: CategoryService = Depends(get_category_service)):
    data = await asyncio.to_thread(cat_svc.load_categories)
    return {"categories": data.get("categories", [])}


@router.get("/summary")
async def get_categories_summary(
    request: Request,
    use_source_filters: bool = Query(False),
    cat_svc: CategoryService = Depends(get_category_service),
    cache: CacheService = Depends(get_cache_service),
):
    """Lightweight endpoint returning only id/name/icon/mode/item_count.

    Used by the browse nav pills — avoids loading full item arrays. With
    ``use_source_filters``, ``title_count`` leaves out what the rules hide.
    """
    return {
        "categories": await cache.reads.run(
            request, cache.browse_version, cat_svc.load_categories_summary, use_source_filters
        )
    }


@router.get("/progress")
async def get_categories_progress(cat_svc: CategoryService = Depends(get_category_service)):
    """Whether the automatic categories follow the rules of the sources, and how far their update is."""
    return await asyncio.to_thread(lambda: cat_svc.rules_progress)


@router.post("/update")
async def update_outdated_categories(cat_svc: CategoryService = Depends(get_category_service)):
    """Bring the categories in line with the last rules of the sources. Answers at once: see ``/progress``."""
    cat_svc.update_outdated()
    return cat_svc.rules_progress


@router.post("")
async def create_category(request: Request, cat_svc: CategoryService = Depends(get_category_service)):
    try:
        body = await request.json()
    except Exception:
        return JSONResponse({"error": "Invalid JSON"}, status_code=400)

    name = body.get("name", "").strip()
    if not name:
        return JSONResponse({"error": "Category name is required"}, status_code=400)

    mode = body.get("mode", "manual")
    if mode not in ("manual", "automatic"):
        return JSONResponse({"error": "Invalid mode"}, status_code=400)

    content_types = [t for t in body.get("content_types", ["live", "vod", "series"]) if t in {"live", "vod", "series"}]
    if not content_types:
        content_types = ["live", "vod", "series"]

    new_category = {
        "id": str(uuid.uuid4()),
        "name": name,
        "icon": body.get("icon", "📁"),
        "mode": mode,
        "content_types": content_types,
        "items": [],
        "patterns": body.get("patterns", []),
        "pattern_logic": body.get("pattern_logic", "or"),
        "use_source_filters": body.get("use_source_filters", False),
        "notify_telegram": body.get("notify_telegram", False),
        "recently_added_days": body.get("recently_added_days", 0),
        "cached_items": [],
        "last_refresh": None,
    }

    cat_svc.save_category(new_category)

    if mode == "automatic":
        await asyncio.to_thread(cat_svc.refresh_single_pattern_category, new_category["id"])
        new_category = await asyncio.to_thread(cat_svc.get_category_by_id, new_category["id"], False) or new_category

    cat_svc.prepare_views()
    journal("settings", f"Category created: {name}", {"mode": mode, "content_types": content_types})
    return {"status": "created", "category": new_category}


@router.get("/{category_id}")
async def get_category(category_id: str, cat_svc: CategoryService = Depends(get_category_service)):
    cat = await asyncio.to_thread(cat_svc.get_category_by_id, category_id)
    if cat is None:
        return JSONResponse({"error": "Category not found"}, status_code=404)
    return {"category": cat}


@router.put("/{category_id}")
async def update_category(category_id: str, request: Request, cat_svc: CategoryService = Depends(get_category_service)):
    try:
        body = await request.json()
    except Exception:
        return JSONResponse({"error": "Invalid JSON"}, status_code=400)

    # Without waiting until it is saved: two changes at once must not undo each other.
    categories = cat_svc.load_categories(cached=False)["categories"]
    category = next((category for category in categories if category["id"] == category_id), None)

    if category is None:
        return JSONResponse({"error": "Category not found"}, status_code=404)

    before = dict(category)
    if "name" in body:
        category["name"] = body["name"].strip()
    if "icon" in body:
        category["icon"] = body["icon"]
    if "mode" in body and body["mode"] in ("manual", "automatic"):
        old_mode = category.get("mode")
        category["mode"] = body["mode"]
        if old_mode != body["mode"]:
            if body["mode"] == "manual":
                category["cached_items"] = []
            else:
                category["items"] = []
    if "content_types" in body:
        category["content_types"] = [t for t in body["content_types"] if t in {"live", "vod", "series"}]
    for k in ("patterns", "pattern_logic", "use_source_filters", "notify_telegram", "recently_added_days"):
        if k in body:
            category[k] = body[k]

    cat_svc.save_category(category)

    if changes := differences(before, category, [field for field in body if field in category]):
        journal("settings", f"Category changed: {category['name']}", changes)

    if category.get("mode") == "automatic":
        await asyncio.to_thread(cat_svc.refresh_single_pattern_category, category_id)
    category = await asyncio.to_thread(cat_svc.get_category_by_id, category_id, False) or category
    cat_svc.prepare_views()

    return {"status": "updated", "category": category}


@router.delete("/{category_id}")
async def delete_category(category_id: str, cat_svc: CategoryService = Depends(get_category_service)):
    category = cat_svc.get_category_definition_by_id(category_id)
    if category is not None:
        await asyncio.to_thread(cat_svc.delete_category, category_id)
        journal("settings", f"Category deleted: {category['name']}")
        return {"status": "deleted"}
    return JSONResponse({"error": "Category not found"}, status_code=404)


@router.post("/{category_id}/items")
async def add_item_to_category(category_id: str, request: Request, cat_svc: CategoryService = Depends(get_category_service)):
    try:
        body = await request.json()
    except Exception:
        return JSONResponse({"error": "Invalid JSON"}, status_code=400)

    content_type = body.get("content_type")
    item_id = str(body.get("id", ""))
    source_id = body.get("source_id", "")
    if content_type not in ("vod", "series", "live"):
        return JSONResponse({"error": "Invalid content type"}, status_code=400)
    if not item_id:
        return JSONResponse({"error": "Missing item id"}, status_code=400)

    # Without waiting until it is saved: two changes at once must not undo each other.
    categories = cat_svc.load_categories(cached=False)["categories"]
    category = next((category for category in categories if category["id"] == category_id), None)
    if category is None:
        return JSONResponse({"error": "Category not found"}, status_code=404)
    if category.get("mode") != "manual":
        return JSONResponse({"error": "Cannot add items to automatic categories"}, status_code=400)
    if content_type not in category.get("content_types", []):
        return JSONResponse({"error": f"Category does not accept {content_type} content"}, status_code=400)

    for item in category.get("items", []):
        if item.get("id") == item_id and item.get("source_id") == source_id and item.get("content_type") == content_type:
            return {"status": "already_exists", "message": "Item already in category"}

    category["items"].append({
        "id": item_id,
        "source_id": source_id,
        "content_type": content_type,
        "added_at": now_iso(),
    })
    cat_svc.save_category(category)
    cat_svc.prepare_views()
    title = cat_svc.get_item_details_from_cache(item_id, source_id, content_type).get("name", item_id)
    journal("settings", f"Added to the category {category['name']}: {title}")
    return {"status": "added", "message": f"Added to {category['name']}"}


@router.delete("/{category_id}/items/{content_type}/{source_id}/{item_id}")
async def remove_item_from_category(
    category_id: str, content_type: str, source_id: str, item_id: str,
    cat_svc: CategoryService = Depends(get_category_service),
):
    if content_type not in ("vod", "series", "live"):
        return JSONResponse({"error": "Invalid content type"}, status_code=400)

    # Without waiting until it is saved: two changes at once must not undo each other.
    categories = cat_svc.load_categories(cached=False)["categories"]
    category = next((category for category in categories if category["id"] == category_id), None)
    if category is None:
        return JSONResponse({"error": "Category not found"}, status_code=404)
    if category.get("mode") != "manual":
        return JSONResponse({"error": "Cannot remove items from automatic categories"}, status_code=400)

    original_count = len(category.get("items", []))
    category["items"] = [
        item for item in category.get("items", [])
        if not (item.get("id") == item_id and item.get("source_id") == source_id and item.get("content_type") == content_type)
    ]
    if len(category["items"]) < original_count:
        cat_svc.save_category(category)
        cat_svc.prepare_views()
        title = cat_svc.get_item_details_from_cache(item_id, source_id, content_type).get("name", item_id)
        journal("settings", f"Removed from the category {category['name']}: {title}")
        return {"status": "removed", "message": f"Removed from {category['name']}"}
    return {"status": "not_found", "message": "Item not found in category"}


@router.post("/refresh")
async def refresh_categories(cat_svc: CategoryService = Depends(get_category_service)):
    await cat_svc.refresh_pattern_categories_async(notify=False)
    cat_svc.prepare_views()
    journal("settings", "Automatic categories refreshed by hand")
    return {"status": "refreshed"}
