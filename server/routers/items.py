"""CRUD endpoints for items."""

import uuid
from typing import Optional

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from ..db.database import get_session
from ..db.models import Item

router = APIRouter()


class ItemCreate(BaseModel):
    name: str
    description: Optional[str] = None


class ItemUpdate(BaseModel):
    name: Optional[str] = None
    description: Optional[str] = None


class ItemResponse(BaseModel):
    id: uuid.UUID
    name: str
    description: Optional[str]
    created_at: str
    updated_at: str

    model_config = {"from_attributes": True}


@router.get("/items", response_model=list[ItemResponse])
async def list_items(session: AsyncSession = Depends(get_session)):
    """List all items."""
    result = await session.execute(select(Item).order_by(Item.created_at.desc()))
    items = result.scalars().all()
    return [
        ItemResponse(
            id=item.id,
            name=item.name,
            description=item.description,
            created_at=item.created_at.isoformat(),
            updated_at=item.updated_at.isoformat(),
        )
        for item in items
    ]


@router.post("/items", response_model=ItemResponse, status_code=201)
async def create_item(data: ItemCreate, session: AsyncSession = Depends(get_session)):
    """Create a new item."""
    item = Item(name=data.name, description=data.description)
    session.add(item)
    await session.commit()
    await session.refresh(item)
    return ItemResponse(
        id=item.id,
        name=item.name,
        description=item.description,
        created_at=item.created_at.isoformat(),
        updated_at=item.updated_at.isoformat(),
    )


@router.get("/items/{item_id}", response_model=ItemResponse)
async def get_item(item_id: uuid.UUID, session: AsyncSession = Depends(get_session)):
    """Get a single item by ID."""
    item = await session.get(Item, item_id)
    if not item:
        raise HTTPException(status_code=404, detail="Item not found")
    return ItemResponse(
        id=item.id,
        name=item.name,
        description=item.description,
        created_at=item.created_at.isoformat(),
        updated_at=item.updated_at.isoformat(),
    )


@router.put("/items/{item_id}", response_model=ItemResponse)
async def update_item(
    item_id: uuid.UUID,
    data: ItemUpdate,
    session: AsyncSession = Depends(get_session),
):
    """Update an item."""
    item = await session.get(Item, item_id)
    if not item:
        raise HTTPException(status_code=404, detail="Item not found")
    if data.name is not None:
        item.name = data.name
    if data.description is not None:
        item.description = data.description
    await session.commit()
    await session.refresh(item)
    return ItemResponse(
        id=item.id,
        name=item.name,
        description=item.description,
        created_at=item.created_at.isoformat(),
        updated_at=item.updated_at.isoformat(),
    )


@router.delete("/items/{item_id}", status_code=204)
async def delete_item(item_id: uuid.UUID, session: AsyncSession = Depends(get_session)):
    """Delete an item."""
    item = await session.get(Item, item_id)
    if not item:
        raise HTTPException(status_code=404, detail="Item not found")
    await session.delete(item)
    await session.commit()
