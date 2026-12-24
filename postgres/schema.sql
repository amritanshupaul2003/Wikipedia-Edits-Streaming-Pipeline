CREATE TABLE edit_counts (
    window_start  timestamptz NOT NULL,
    wiki          text        NOT NULL,
    is_bot        boolean     NOT NULL,
    edits         bigint      NOT NULL,
    bytes_changed bigint      NOT NULL,
    updated_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (window_start, wiki, is_bot)
);
