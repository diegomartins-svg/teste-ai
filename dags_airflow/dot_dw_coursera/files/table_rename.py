from enum import Enum

class table_rename(Enum):
    usage_report = {
            'Name':'name',
            'Email':'email',
            'External Id':'external_id',
            'Course':'course',
            'Course ID':'course_id',
            'Course Slug':'course_slug',
            'University':'university',
            'Enrollment Time':'enrollment_time',
            'Class Start Time':'class_start_time',
            'Class End Time':'class_end_time',
            'Last Course Activity Time':'last_course_activity_time',
            'Overall Progress':'overall_progress',
            'Estimated Learning Hours':'estimated_learning_hours',
            'Completed':'completed',
            'Removed From Program':'removed_from_program',
            'Program Slug':'program_slug',
            'Program Name':'program_name',
            'Enrollment Source':'enrollment_source',
            'Completion Time':'completion_time',
            'Course Grade':'course_grade',
            'Course Certificate URL':'course_certificate_url',
            'Contract':'contract',
            'Course Type':'course_type',
            'Cliente':'cliente',
            'Arquivo':'arquivo',
            'Data_arquivo':'data_arquivo'
    }

    user_filtering_exports = {
            'Full Name': 'full_name',
            'Email': 'email',
            'Join Date': 'join_date',
            'Invitation Date': 'invitation_date',
            'Programs': 'programs',
            'Contracts': 'contracts',
            'Enrollments': 'enrollments',
            '# Enrollments': 'n_enrollments',
            '# Completions': 'completions',
            'External ID': 'external_id',
            'Latest Activity Date': 'latest_activity_date',
            'Deleted Date': 'deleted_date',
            'Is Soft Deleted': 'is_soft_deleted',
            'Business Unit': 'business_unit',
            'Business Unit 2': 'business_unit_2',
            'Job Title': 'job_title',
            'Location Country': 'location_country',
            'Location Region': 'location_region',
            'Location City': 'location_city',
            'Manager Name': 'manager_name',
            'Manager Email': 'manager_email',
            'Job Type': 'job_type'
    }

    membership_report = {
                'Name':'name',
                'Email':'email',
                'External Id':'external_id',
                'Program Name':'program_name',
                'Program Slug':'program_slug',
                '# Enrolled Courses':'enrolled_courses',
                '# Completed Courses':'completed_courses',
                'Member State':'member_state',
                'Join Date':'join_date',
                'Invitation Date':'invitation_date',
                'Last Activity Time':'last_activity_time',
                'Contract(s)':'contracts'
    }