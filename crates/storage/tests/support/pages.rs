use std::io::{self, ErrorKind};

use pg_spd_storage::{
    StorageBackendOps,
    store::{Fork, OperationMode, PageStore, RelationId},
};

pub const PAGE: usize = 8192;
pub const MAIN: RelationId = RelationId {
    tablespace: 8000,
    database: 100,
    relfilenumber: 200,
    fork: Fork::Main,
};

pub fn assert_error<T>(result: io::Result<T>, expected: ErrorKind) {
    assert_eq!(result.err().expect("operation must fail").kind(), expected);
}

pub async fn page_contract(store: &mut PageStore<impl StorageBackendOps>) -> io::Result<()> {
    for fork in [Fork::Main, Fork::FreeSpaceMap, Fork::VisibilityMap] {
        store
            .create(RelationId { fork, ..MAIN }, OperationMode::Normal)
            .await?;
    }
    assert_eq!(store.nblocks(MAIN)?, 0);
    store.extend(MAIN, 2, &[17; PAGE]).await?;
    assert_eq!(store.nblocks(MAIN)?, 3);
    let mut pages = vec![255; 3 * PAGE];
    store.read_pages(MAIN, 0, &mut pages).await?;
    assert_eq!(&pages[..2 * PAGE], vec![0; 2 * PAGE]);
    assert_eq!(&pages[2 * PAGE..], [17; PAGE]);

    store.write_pages(MAIN, 0, &[29; PAGE]).await?;
    assert_error(
        store.read_pages(MAIN, 3, &mut [0; PAGE]).await,
        ErrorKind::InvalidInput,
    );
    assert_error(
        store.write_pages(MAIN, 3, &[1; PAGE]).await,
        ErrorKind::InvalidInput,
    );
    assert_error(
        store.extend(MAIN, 0, &[1; PAGE]).await,
        ErrorKind::InvalidInput,
    );
    assert_error(
        store.write_pages(MAIN, 0, &[1]).await,
        ErrorKind::InvalidInput,
    );
    assert_error(
        store.zero_extend(MAIN, u32::MAX, 1).await,
        ErrorKind::InvalidInput,
    );
    assert_error(store.zero_extend(MAIN, 3, 0).await, ErrorKind::InvalidInput);
    assert_error(store.truncate(MAIN, 4).await, ErrorKind::InvalidInput);

    store.zero_extend(MAIN, 3, 2).await?;
    store.write_pages(MAIN, 3, &[31; 2 * PAGE]).await?;
    store.truncate(MAIN, 1).await?;
    assert_error(
        store.read_pages(MAIN, 1, &mut [0; PAGE]).await,
        ErrorKind::InvalidInput,
    );
    store.zero_extend(MAIN, 1, 4).await?;
    let mut pages = vec![255; 5 * PAGE];
    store.read_pages(MAIN, 0, &mut pages).await?;
    assert_eq!(&pages[..PAGE], [29; PAGE]);
    assert_eq!(&pages[PAGE..], vec![0; 4 * PAGE]);
    assert_eq!(
        store.nblocks(RelationId {
            fork: Fork::FreeSpaceMap,
            ..MAIN
        })?,
        0
    );
    store
        .extend(
            RelationId {
                fork: Fork::VisibilityMap,
                ..MAIN
            },
            0,
            &[41; PAGE],
        )
        .await?;
    store.sync().await
}
