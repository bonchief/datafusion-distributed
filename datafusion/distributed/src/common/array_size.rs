use datafusion::arrow::array::{
    Array, AsArray, GenericByteViewArray, GenericListArray, GenericListViewArray, OffsetSizeTrait,
    RunArray,
};
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::arrow::datatypes::{
    ByteViewType, DataType, Int16Type, Int32Type, Int64Type, RunEndIndexType, UnionMode,
};
use std::mem::size_of;

/// Returns the logical byte size of an [Array]'s slice, excluding unused backing-buffer capacity.
///
/// Arrow's `ArrayData::get_slice_memory_size` counts the full capacity of every variadic buffer
/// retained by a zero-copy view slice (`Utf8View`, `BinaryView`). Here we instead count the
/// slice's view headers, the non-inlined bytes referenced by its views (matching the data size
/// after `gc()`), and its null bitmap, and recurse through nested types so views inside them are
/// measured the same way.
pub(crate) fn array_slice_size(array: &dyn Array) -> usize {
    if let Some(width) = array.data_type().primitive_width() {
        return array.len() * width + null_bitmap_size(array);
    }

    match array.data_type() {
        DataType::Utf8View => byte_view_slice_size(array.as_string_view()),
        DataType::BinaryView => byte_view_slice_size(array.as_binary_view()),
        DataType::Struct(_) => {
            null_bitmap_size(array)
                + array
                    .as_struct()
                    .columns()
                    .iter()
                    .map(|col| array_slice_size(col.as_ref()))
                    .sum::<usize>()
        }
        DataType::List(_) => list_slice_size(array.as_list::<i32>()),
        DataType::LargeList(_) => list_slice_size(array.as_list::<i64>()),
        DataType::ListView(_) => list_view_slice_size(array.as_list_view::<i32>()),
        DataType::LargeListView(_) => list_view_slice_size(array.as_list_view::<i64>()),
        DataType::FixedSizeList(_, _) => {
            null_bitmap_size(array) + array_slice_size(array.as_fixed_size_list().values().as_ref())
        }
        DataType::Map(_, _) => {
            let map = array.as_map();
            (map.len() + 1) * size_of::<i32>()
                + null_bitmap_size(array)
                + offset_sliced_size(map.len(), map.offsets(), map.entries())
        }
        DataType::Dictionary(_, _) => {
            let dict = array.as_any_dictionary();
            array_slice_size(dict.keys()) + array_slice_size(dict.values().as_ref())
        }
        DataType::Union(fields, mode) => {
            let union = array.as_union();
            let type_ids = union.len() * size_of::<i8>();
            let offsets = match mode {
                UnionMode::Sparse => 0,
                UnionMode::Dense => union.len() * size_of::<i32>(),
            };
            let children: usize = fields
                .iter()
                .map(|(type_id, _)| array_slice_size(union.child(type_id).as_ref()))
                .sum();
            type_ids + offsets + children
        }
        DataType::RunEndEncoded(run_ends, _) => match run_ends.data_type() {
            DataType::Int16 => run_slice_size(array.as_run::<Int16Type>()),
            DataType::Int32 => run_slice_size(array.as_run::<Int32Type>()),
            DataType::Int64 => run_slice_size(array.as_run::<Int64Type>()),
            _ => 0,
        },
        _ => array.to_data().get_slice_memory_size().unwrap_or(0),
    }
}

fn byte_view_slice_size<T: ByteViewType>(array: &GenericByteViewArray<T>) -> usize {
    let views_bytes = array.len() * size_of::<u128>();
    let data_bytes = if array.data_buffers().is_empty() {
        0
    } else {
        array.total_buffer_bytes_used()
    };
    views_bytes + data_bytes + null_bitmap_size(array)
}

fn list_slice_size<O: OffsetSizeTrait>(list: &GenericListArray<O>) -> usize {
    (list.len() + 1) * size_of::<O>()
        + null_bitmap_size(list)
        + offset_sliced_size(list.len(), list.offsets(), list.values().as_ref())
}

fn list_view_slice_size<O: OffsetSizeTrait>(list: &GenericListViewArray<O>) -> usize {
    let values_size: usize = list
        .iter()
        .flatten()
        .map(|slice| array_slice_size(slice.as_ref()))
        .sum();
    list.len() * 2 * size_of::<O>() + null_bitmap_size(list) + values_size
}

fn run_slice_size<R: RunEndIndexType>(array: &RunArray<R>) -> usize {
    let values = array.values_slice();
    values.len() * size_of::<R::Native>() + array_slice_size(values.as_ref())
}

fn offset_sliced_size<O: OffsetSizeTrait>(
    len: usize,
    offsets: &OffsetBuffer<O>,
    values: &dyn Array,
) -> usize {
    let start = offsets[0].as_usize();
    let end = offsets[len].as_usize();
    if start == 0 && end == values.len() {
        array_slice_size(values)
    } else {
        let sliced = values.slice(start, end.saturating_sub(start));
        array_slice_size(sliced.as_ref())
    }
}

fn null_bitmap_size(array: &dyn Array) -> usize {
    if array.nulls().is_some() {
        array.len().div_ceil(8)
    } else {
        0
    }
}
