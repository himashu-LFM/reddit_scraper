"""Post and comment query endpoints. Cursor-paginated and always bounded."""

from __future__ import annotations

from datetime import datetime

from fastapi import APIRouter, HTTPException, Query, status

from app.api.dependencies import AuthDep, LimitDep, SessionDep, normalize_datetime
from app.api.schemas import (
    CommentOut,
    CommentPage,
    PostOut,
    PostPage,
    SubredditListOut,
    SubredditOut,
)
from app.services import query_service

router = APIRouter(tags=["data"])


@router.get(
    "/posts",
    response_model=PostPage,
    summary="Query collected posts",
    responses={400: {"description": "Malformed cursor"}},
)
async def list_posts(
    session: SessionDep,
    _principal: AuthDep,
    limit: LimitDep,
    subreddit: str | None = Query(default=None, examples=["technology"]),
    author: str | None = Query(default=None),
    keyword: str | None = Query(
        default=None, description="Restrict to posts matched by this search keyword."
    ),
    search: str | None = Query(
        default=None, max_length=200, description="Substring match on title/selftext."
    ),
    start_date: datetime | None = Query(default=None),
    end_date: datetime | None = Query(default=None),
    min_score: int | None = Query(default=None),
    max_score: int | None = Query(default=None),
    include_deleted: bool = Query(default=True),
    sort: query_service.SortField = Query(default="created_utc"),
    order: str = Query(default="desc", pattern="^(asc|desc)$"),
    cursor: str | None = Query(
        default=None, description="Opaque keyset cursor from the previous page."
    ),
) -> PostPage:
    """Filter by subreddit, keyword, author, date range and score.

    Pagination is cursor-based: pass the returned `next_cursor` to get the next
    page. Database offsets are deliberately not exposed — they degrade badly at
    scale and leak row positions.
    """
    filters = query_service.PostFilters(
        subreddit=subreddit,
        author=author,
        keyword=keyword,
        search=search,
        start_date=normalize_datetime(start_date),
        end_date=normalize_datetime(end_date),
        min_score=min_score,
        max_score=max_score,
        include_deleted=include_deleted,
    )
    try:
        stmt = query_service.build_post_query(
            filters, sort=sort, descending=(order == "desc"), cursor=cursor, limit=limit
        )
    except query_service.InvalidCursor as exc:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "invalid cursor") from exc

    rows, next_cursor = await query_service.paginate(session, stmt, limit, sort)
    return PostPage(
        items=[PostOut.model_validate(r) for r in rows],
        next_cursor=next_cursor,
        limit=limit,
        has_more=next_cursor is not None,
    )


@router.get(
    "/posts/{reddit_id}",
    response_model=PostOut,
    summary="Fetch one stored post",
    responses={404: {"description": "Post not collected"}},
)
async def get_post(reddit_id: str, session: SessionDep, _principal: AuthDep) -> PostOut:
    """Reads from storage only — this never triggers a Reddit request."""
    post = await query_service.get_post(session, reddit_id)
    if post is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"post {reddit_id} not collected")
    return PostOut.model_validate(post)


@router.get("/comments", response_model=CommentPage, summary="Query collected comments")
async def list_comments(
    session: SessionDep,
    _principal: AuthDep,
    limit: LimitDep,
    post_id: str | None = Query(default=None, description="Reddit post id, e.g. 1a2b3c"),
    subreddit: str | None = Query(default=None),
    author: str | None = Query(default=None),
    start_date: datetime | None = Query(default=None),
    end_date: datetime | None = Query(default=None),
    min_score: int | None = Query(default=None),
    max_score: int | None = Query(default=None),
    include_deleted: bool = Query(default=True),
    sort: query_service.SortField = Query(default="created_utc"),
    order: str = Query(default="desc", pattern="^(asc|desc)$"),
    cursor: str | None = Query(default=None),
) -> CommentPage:
    filters = query_service.CommentFilters(
        post_id=post_id,
        subreddit=subreddit,
        author=author,
        start_date=normalize_datetime(start_date),
        end_date=normalize_datetime(end_date),
        min_score=min_score,
        max_score=max_score,
        include_deleted=include_deleted,
    )
    try:
        stmt = query_service.build_comment_query(
            filters, sort=sort, descending=(order == "desc"), cursor=cursor, limit=limit
        )
    except query_service.InvalidCursor as exc:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "invalid cursor") from exc

    rows, next_cursor = await query_service.paginate(session, stmt, limit, sort)
    return CommentPage(
        items=[CommentOut.model_validate(r) for r in rows],
        next_cursor=next_cursor,
        limit=limit,
        has_more=next_cursor is not None,
    )


@router.get("/subreddits", response_model=SubredditListOut, summary="List known subreddits")
async def list_subreddits(
    session: SessionDep,
    _principal: AuthDep,
    limit: LimitDep,
    offset: int = Query(default=0, ge=0),
) -> SubredditListOut:
    """Subreddit metadata cached from `/r/{sub}/about`, refreshed at most hourly."""
    rows, total = await query_service.list_subreddits(session, limit, offset)
    return SubredditListOut(
        items=[SubredditOut.model_validate(r) for r in rows],
        total=total,
        limit=limit,
        offset=offset,
    )
