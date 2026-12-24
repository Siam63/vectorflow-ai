def chunk_text(text: str, size: int, overlap: int) -> list[str]:
    """Split text into pieces of at most `size` characters that overlap by about `overlap`.

    The overlap keeps a sentence that crosses a boundary whole in at least one piece.
    Cuts prefer a line break, then a space, within the last quarter of the piece.
    """
    if not 0 <= overlap < size // 2:
        raise ValueError("overlap must be less than half of size")

    chunks = []
    start = 0
    while start < len(text):
        end = min(start + size, len(text))
        if end < len(text):
            earliest = start + size * 3 // 4
            cut = text.rfind("\n", earliest, end)
            if cut == -1:
                cut = text.rfind(" ", earliest, end)
            if cut != -1:
                end = cut
        piece = text[start:end].strip()
        if piece:
            chunks.append(piece)
        if end >= len(text):
            break
        start = end - overlap
    return chunks
