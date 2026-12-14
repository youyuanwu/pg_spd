//! Conservative cluster-wide guards for unsupported external-storage lifecycles.

use std::ffi::{CStr, c_char, c_int, c_void};

use pgrx::{list::List, prelude::*};

static mut PREVIOUS_UTILITY: pg_sys::ProcessUtility_hook_type = None;
static mut PREVIOUS_OBJECT_ACCESS: pg_sys::object_access_hook_type = None;

fn unsupported(operation: &str) -> ! {
    pgrx::ereport!(
        ERROR,
        PgSqlErrorCode::ERRCODE_FEATURE_NOT_SUPPORTED,
        format!("{operation} is not supported in restricted pg_spd service mode")
    );
}

unsafe fn check_utility(node: *mut pg_sys::Node) {
    use pg_sys::{AlterTableType as Alter, NodeTag};
    pgrx::memcx::current_context(|context| unsafe {
        match (*node).type_ {
            NodeTag::T_CreatedbStmt
            | NodeTag::T_DropdbStmt
            | NodeTag::T_AlterDatabaseStmt
            | NodeTag::T_AlterTableMoveAllStmt
            | NodeTag::T_CreateTableSpaceStmt
            | NodeTag::T_DropTableSpaceStmt => {
                unsupported("database/tablespace lifecycle or migration")
            }
            NodeTag::T_CreateStmt => {
                let relation = (*node.cast::<pg_sys::CreateStmt>()).relation;
                if (*relation).relpersistence as u8 == pg_sys::RELPERSISTENCE_UNLOGGED {
                    unsupported("unlogged relations");
                }
            }
            NodeTag::T_CreateTableAsStmt => {
                let into = (*node.cast::<pg_sys::CreateTableAsStmt>()).into;
                if (*(*into).rel).relpersistence as u8 == pg_sys::RELPERSISTENCE_UNLOGGED {
                    unsupported("unlogged relations");
                }
            }
            NodeTag::T_AlterTableStmt => {
                let commands = List::<*mut c_void>::downcast_ptr_in_memcx(
                    (*node.cast::<pg_sys::AlterTableStmt>()).cmds,
                    context,
                )
                .expect("ALTER TABLE command list");
                for &command in commands.iter() {
                    assert_eq!(
                        (*command.cast::<pg_sys::Node>()).type_,
                        NodeTag::T_AlterTableCmd
                    );
                    if matches!(
                        (*command.cast::<pg_sys::AlterTableCmd>()).subtype,
                        Alter::AT_SetUnLogged
                            | Alter::AT_SetLogged
                            | Alter::AT_SetTableSpace
                            | Alter::AT_SetAccessMethod
                    ) {
                        unsupported("relation persistence, access-method, or tablespace changes");
                    }
                }
            }
            NodeTag::T_ReindexStmt => {
                let options = List::<*mut c_void>::downcast_ptr_in_memcx(
                    (*node.cast::<pg_sys::ReindexStmt>()).params,
                    context,
                )
                .expect("REINDEX option list");
                for &option in options.iter() {
                    assert_eq!((*option.cast::<pg_sys::Node>()).type_, NodeTag::T_DefElem);
                    if CStr::from_ptr((*option.cast::<pg_sys::DefElem>()).defname) == c"tablespace"
                    {
                        unsupported("REINDEX TABLESPACE");
                    }
                }
            }
            _ => {}
        }
    });
}

#[pg_guard]
#[allow(
    clippy::too_many_arguments,
    reason = "PostgreSQL ProcessUtility hook ABI"
)]
unsafe extern "C-unwind" fn utility(
    pstmt: *mut pg_sys::PlannedStmt,
    query: *const c_char,
    read_only: bool,
    context: pg_sys::ProcessUtilityContext::Type,
    params: pg_sys::ParamListInfo,
    environment: *mut pg_sys::QueryEnvironment,
    dest: *mut pg_sys::DestReceiver,
    completion: *mut pg_sys::QueryCompletion,
) {
    // Reject before catalog/storage mutations, including nested utility statements.
    unsafe { check_utility((*pstmt).utilityStmt) };
    if let Some(previous) = unsafe { PREVIOUS_UTILITY } {
        unsafe {
            pg_sys::ffi::pg_guard_ffi_boundary(|| {
                previous(
                    pstmt,
                    query,
                    read_only,
                    context,
                    params,
                    environment,
                    dest,
                    completion,
                )
            });
        }
    } else {
        unsafe {
            pg_sys::standard_ProcessUtility(
                pstmt,
                query,
                read_only,
                context,
                params,
                environment,
                dest,
                completion,
            )
        };
    }
}

#[pg_guard]
unsafe extern "C-unwind" fn object_access(
    access: pg_sys::ObjectAccessType::Type,
    classid: pg_sys::Oid,
    objectid: pg_sys::Oid,
    subid: c_int,
    arg: *mut c_void,
) {
    if access == pg_sys::ObjectAccessType::OAT_FUNCTION_EXECUTE
        && classid == pg_sys::ProcedureRelationId
    {
        if [
            pg_sys::F_PG_DATABASE_SIZE_OID,
            pg_sys::F_PG_TABLESPACE_SIZE_OID,
        ]
        .contains(&objectid)
        {
            unsupported("filesystem-based size reporting");
        }
        match objectid.to_u32() {
            pg_sys::F_PG_BACKUP_START | pg_sys::F_PG_BACKUP_STOP => unsupported("physical backup"),
            pg_sys::F_PG_RELATION_SIZE_REGCLASS
            | pg_sys::F_PG_RELATION_SIZE_REGCLASS_TEXT
            | pg_sys::F_PG_TABLE_SIZE
            | pg_sys::F_PG_INDEXES_SIZE
            | pg_sys::F_PG_TOTAL_RELATION_SIZE
            | pg_sys::F_PG_DATABASE_SIZE_NAME
            | pg_sys::F_PG_TABLESPACE_SIZE_NAME => unsupported("filesystem-based size reporting"),
            _ => {}
        }
    }
    if let Some(previous) = unsafe { PREVIOUS_OBJECT_ACCESS } {
        unsafe {
            pg_sys::ffi::pg_guard_ffi_boundary(|| previous(access, classid, objectid, subid, arg));
        }
    }
}

pub(super) fn install() {
    unsafe {
        PREVIOUS_UTILITY = pg_sys::ProcessUtility_hook;
        pg_sys::ProcessUtility_hook = Some(utility);
        PREVIOUS_OBJECT_ACCESS = pg_sys::object_access_hook;
        pg_sys::object_access_hook = Some(object_access);
    }
}
